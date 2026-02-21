# Collie Commander — Vision & Scenario

## 한 줄 요약

**Claude Code 인스턴스들이 Board를 통해 협업하고, 경험을 축적해 스스로 진화하는 시스템.**

---

## 전체 구조

```
Human
  │
  ▼
Dashboard (web :3001) ──────────────────────────┐
  │                                             │
  │ Board item 생성 / Chat                      │
  ▼                                             │
NATS JetStream ◄─────────────────────────────── ┘
  │
  ├── hub.chat       ← 집단 채팅 (human + 모든 에이전트)
  ├── hub.input.*    ← 각 에이전트 stdin
  ├── hub.output.*   ← 각 에이전트 stdout
  ├── board.updated.*← board item 상태 변경 알림
  └── collie_board   ← NATS KV (board items 영속 저장)
       collie_agents ← NATS KV (에이전트 등록)
  │
collie-commander run (daemon)
  ├── tester PTY   (Claude Code)
  ├── debugger PTY (Claude Code)
  ├── architect PTY(Claude Code)
  └── programmer PTY(Claude Code)
  │
  ├── Board Watcher: board.updated.* → 담당 에이전트 stdin
  └── Chat Broadcast: hub.chat → 모든 에이전트 stdin
```

---

## Board Pipeline (자동화 사이클)

```
Human: "WS connection crash under load"
  │
  ▼ [Board item 생성, status=OPEN]
  │
  ├── Board Watcher: OPEN → tester stdin으로 [BOARD_TASK] 전송
  │
  ▼ tester (Claude Code)
  │   - 코드/로그 분석, 재현 시도
  │   - collie-commander board update <id> --status testing --test-result "..."
  │
  ├── Board Watcher: TESTING → debugger stdin으로 전송
  │
  ▼ debugger (Claude Code)
  │   - 근본 원인 추적
  │   - collie-commander board update <id> --status debugging --root-cause "..."
  │
  ├── Board Watcher: DEBUGGING → architect stdin으로 전송
  │
  ▼ architect (Claude Code)
  │   - 구조적 변경 결정
  │   - collie-commander board update <id> --status architecting --decision "..."
  │
  ├── Board Watcher: ARCHITECTING → programmer stdin으로 전송
  │
  ▼ programmer (Claude Code)
  │   - 구현
  │   - collie-commander board update <id> --status coding --implementation "..."
  │
  ▼ [status=DONE]
```

---

## 자가학습 루프 (Growth Loop)

에이전트가 board item을 처리할 때마다:

```
처리 완료
  │
  ▼
~/.claude/logs/<agent>.log 에 기록
  │  TASK: board item 처리
  │  APPLIED_PATTERN: YES/NO
  │  PATTERN: 새로 발견한 패턴
  │
  ▼
/growth-loop
  │
  ├── 로그 vs Learned Patterns 대조
  ├── 불일치 → Learned Patterns 수정
  └── 반복 패턴 → Principles로 승격
  │
  ▼
다음 board item → 에이전트가 더 잘 처리
```

**핵심**: 로그(객관) vs Learned Patterns(주관)의 불일치 = blindspot.
불일치를 찾아 수정하는 것이 자가진화.

---

## collie.toml 설정

각 에이전트가 어느 Board stage를 담당할지 선언:

```toml
[[agents]]
id = "tester"
command = "claude"
args = ["--dangerously-skip-permissions"]
handles_board_stage = "open"       # status=OPEN 아이템이 오면 이 에이전트로

[[agents]]
id = "debugger"
handles_board_stage = "testing"    # status=TESTING

[[agents]]
id = "architect"
handles_board_stage = "debugging"  # status=DEBUGGING

[[agents]]
id = "programmer"
handles_board_stage = "architecting" # status=ARCHITECTING
```

---

## Docker 실행

```bash
export ANTHROPIC_API_KEY=sk-...
export PROJECT_DIR=/home/dev/dev/13hoola

docker compose up --build

# VNC 데스크탑 (에이전트 실시간 확인)
open http://localhost:6080

# 웹 대시보드 (Board + Chat)
open http://localhost:3001
```

컨테이너 내부 구조 (단일 컨테이너):
- VNC 데스크탑 (:6080 noVNC, :5901 raw VNC)
  - 좌측 tmux pane: `collie run` (에이전트 데몬 로그)
  - 우측 tmux pane: `collie console` (TUI — Agents/Board/Chat 탭)
- 웹 대시보드 (:3001)
- 글로벌 NATS: `msghub.42tabs.com:4222` (컨테이너 내부 + 외부 모두 동일)

에이전트(Claude)가 `collie-commander board update ...` 실행 시
`COLLIE_NATS_URL=nats://nats:4222` env var로 자동으로 올바른 NATS에 연결.

---

## 에이전트가 board item을 처리하는 방법

에이전트(Claude)가 stdin으로 받는 메시지:

```
[BOARD_TASK]
id: abc12345
status: OPEN
title: WS connection crash under load

brief:
봇 3개 + 브라우저 동시 접속 시 15초 후 WS 끊김

Your job: test this.
When done:
  collie-commander board update abc12345 --status testing --test-result "<findings>"
```

에이전트의 `.claude/agents/tester.md`에 "board item을 받으면 어떻게 처리하라"는
지시문이 있으면 자동으로 동작. `provision.workdir`로 프로젝트 디렉토리 설정.

---

## 현재 구현 상태

| 기능 | 상태 |
|------|------|
| NATS JetStream 기반 에이전트 오케스트레이션 | ✅ |
| PTY로 Claude Code 에이전트 스폰 | ✅ |
| Board (NATS KV) — CRUD | ✅ |
| Board Pipeline (status 변경 → 자동 dispatch) | ✅ |
| Group Chat (hub.chat) | ✅ |
| TUI Dashboard (ratatui) | ✅ |
| Web Dashboard (Axum) | ✅ |
| Docker / Docker Compose | ✅ |
| Growth Loop (로그 → Learned Patterns) | ✅ (외부 Claude 세션) |
| MCP 서버 (에이전트용 board/chat 도구) | ⏳ |
| 에이전트 자동 프로비저닝 (provision) | ⏳ |
