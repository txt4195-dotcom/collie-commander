# collie-commander v2 — gRPC 재작업 계획

## 제거
- async-nats (NATS 완전 제거)
- NATS KV, JetStream, pub/sub

## 추가
- tonic (gRPC 서버/클라이언트)
- prost (protobuf)
- rusqlite (SQLite — board, agent 상태)
- tokio::sync::broadcast (in-process fan-out)

## 모듈 구조

```
src/
├── main.rs          CLI (server, console, board, chat, media)
├── build.rs         proto 코드 생성 (tonic-build)
├── proto/           생성된 코드 (build 시 자동)
│
├── agent.rs         PTY 에이전트 스폰/관리 (기존 manager.rs 정리)
├── db.rs            SQLite (board items, agent registry)
├── hub.rs           in-process broadcast 채널들
│                      output_tx: broadcast<AgentOutput>
│                      chat_tx:   broadcast<ChatMessage>
│                      board_tx:  broadcast<BoardItem>
│                      media_tx:  broadcast<MediaFrame>
│
├── server.rs        gRPC CollieHub 구현 (tonic)
│                      SpawnAgent, StopAgent, ListAgents
│                      SendToAgent, StreamOutput
│                      SendChat, StreamChat
│                      CreateItem, GetItem, UpdateItem, WatchItems
│                      SendMedia, StreamMedia
│
├── watcher.rs       Board 파이프라인 자동화
│                      board_tx 구독 → status별 에이전트 stdin 전달
│
├── dashboard.rs     웹 대시보드 (Axum — gRPC 서버에 연결)
└── tui.rs           TUI (tonic gRPC 클라이언트)
```

## 데이터 흐름

```
PTY stdout
    → agent.rs (AgentRunner)
    → hub.output_tx (broadcast)
    → ┌─ StreamOutput gRPC 구독자들
      ├─ watcher.rs (board dispatch)
      └─ tui.rs

chat 전송
    → SendChat gRPC
    → hub.chat_tx
    → ┌─ StreamChat gRPC 구독자들
      └─ 에이전트 stdin (watcher가 포워드)

board item 업데이트
    → UpdateItem gRPC
    → db.rs (SQLite write)
    → hub.board_tx
    → ┌─ WatchItems gRPC 구독자들 (dashboard 실시간)
      └─ watcher.rs (stage별 에이전트 dispatch)

스크린샷 전송
    → SendMedia gRPC (stream)
    → hub.media_tx
    → StreamMedia gRPC 구독자들 (dashboard)
```

## 구현 순서

1. [ ] Cargo.toml — deps 교체
2. [ ] build.rs — tonic-build 설정
3. [ ] db.rs — SQLite schema + CRUD
4. [ ] hub.rs — broadcast 채널 정의
5. [ ] agent.rs — PTY 관리 (manager.rs에서 추출, NATS 제거)
6. [ ] server.rs — gRPC 서비스 구현
7. [ ] watcher.rs — board pipeline + chat broadcast
8. [ ] tui.rs — tonic 클라이언트로 교체
9. [ ] dashboard.rs — gRPC 연동
10. [ ] main.rs — 새 CLI

## CLI

```bash
collie-commander serve              # gRPC 서버 + 에이전트 데몬
collie-commander console            # TUI
collie-commander dashboard          # 웹 대시보드
collie-commander board list/create/update
collie-commander chat send "..."
collie-commander media screenshot <agent_id>
```

## 포트

```
50051  gRPC (Cloudflare 프록시 — HTTP/2)
3001   웹 대시보드 (Axum)
```
