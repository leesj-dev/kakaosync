# kakaosync

macOS의 카카오톡 메시지를 `kakaocli`로 수집해 SQLite(FTS5) 아카이브에 저장하고, ChatGPT / Claude에서 연결해 쓸 수 있는 **읽기 전용 OAuth 2.1 원격 MCP 서버**로 제공하는 도구입니다.

## 배포 구성

1. **단일 상시 켜진 Mac 구성**: 같은 Mac에서 `kakaomcp`와 `kakaosync`를 `127.0.0.1`로 함께 실행합니다. (별도 서버나 사설망 불필요)
2. **2대 분리 구성** *(일상용 Mac에 카카오톡을 로그인해 두는 경우 권장)*: 카카오톡 데스크톱이 로그인된 Mac에서 `kakaosync`를 실행해, 사설망(Tailscale / LAN 등)으로 상시 켜진 호스트의 `kakaomcp`에 push합니다. *(카카오톡은 계정당 데스크톱 동시 로그인이 1대만 허용됩니다.)*

## 아키텍처

- **`kakaosync` (송신 에이전트)**: `GET /ingest/cursor`로 마지막 `log_id`를 조회하고, 그보다 7일 앞(`--overlap`)부터 `kakaocli sync --follow`의 NDJSON 스트림을 마이크로배치로 묶어 재시도/백오프와 함께 전송합니다. 카카오톡은 재접속 후 최신 메시지를 이전 메시지보다 먼저 저장할 수 있으므로, 마지막 `log_id` 이후만 읽으면 누락이 생깁니다. 채팅방 목록(`kakaocli chats --json`)도 주기적으로 동기화합니다.
- **`kakaomcp` (아카이브 및 MCP 서버)**: 단일 순수 Go SQLite DB(`modernc.org/sqlite` + FTS5 `trigram`) 위에 용도별로 분리된 2개의 HTTP 리스너를 띄웁니다.
  - **내부 수집 리스너** (`--ingest-addr`, 루프백 또는 사설망 IP 바인딩): `/healthz`, `GET /ingest/cursor`, `POST /ingest/messages`, `POST /ingest/chats` (Bearer 토큰 인증)
  - **MCP / OAuth 리스너** (`--mcp-addr`, Cloudflare Tunnel 또는 Tailscale Funnel 뒤에 배치): stateless Streamable HTTP MCP 서버(`list_chats`, `get_messages`, `search_messages`, `get_recent_messages`, `get_sync_status`) + Google OIDC OAuth 2.1 + PKCE + Dynamic Client Registration

카카오톡 메시지 전송은 `kakaocli send`에서만 지원하며, MCP 서버에는 전송 도구를 두지 않습니다.

## 빌드 및 테스트

`kakaosync`에는 [`kakaocli` 포크](https://github.com/leesj-dev/kakaocli) 0.6.0 이상이 필요합니다.

```bash
make build
make test
make install # kakaomcp, kakaosync를 ~/.local/bin에 설치
```

## 빠른 시작

### 1. 상시 실행 호스트 (`kakaomcp`)

```bash
export KAKAOSYNC_INGEST_TOKEN="$(openssl rand -hex 24)"
export KAKAOSYNC_PUBLIC_URL="https://mcp.example.com/kakaomcp"
export KAKAOSYNC_GOOGLE_CLIENT_ID="...apps.googleusercontent.com"
export KAKAOSYNC_GOOGLE_CLIENT_SECRET="..."
export KAKAOSYNC_ALLOWED_EMAILS="you@example.com"

kakaomcp \
  --db ~/.kakaosync/kakaosync.db \
  --ingest-addr 127.0.0.1:8787 \
  --mcp-addr 127.0.0.1:8788
```

2대 분리 구성에서는 `--ingest-addr`를 `127.0.0.1:8787` 대신 호스트의 사설망 IP(예: `100.x.y.z:8787`)로 바인딩합니다.

Google Cloud OAuth 클라이언트의 **승인된 리디렉션 URI**:

```text
https://mcp.example.com/kakaomcp/oauth/callback
```

기본 Dynamic Client Registration 허용 콜백은 Claude(`claude.ai`, `claude.com`)와 ChatGPT(`chatgpt.com`)를 포함합니다. HTTPS 리버스 프록시/터널(Cloudflare Tunnel, Tailscale Funnel 등)에는 `127.0.0.1:8788`만 노출하고, 수집 포트는 내부망 전용으로 유지하세요.

### 2. 카카오톡 실행 Mac (`kakaosync`)

```bash
export KAKAOSYNC_INGEST_TOKEN="서버와 동일한 토큰"
kakaosync --server http://127.0.0.1:8787 --backfill
```

2대 분리 구성에서는 `--server`에 호스트의 사설망 수집 주소(예: `http://100.x.y.z:8787`)를 지정합니다.

`--backfill`은 서버가 비어 있을 때만 전체 기록을 보냅니다. 이미 데이터가 있는 서버에서 누락된 메시지를 채우거나 발신자 이름 등을 최신 상태로 고치려면 한 번만 다음을 실행합니다. 전체 기록을 다시 보내고 종료하며, 서버는 새로 추가되거나 바뀐 메시지만 반영합니다.

```bash
kakaosync --server http://127.0.0.1:8787 --resync
```

## launchd 등록

`deploy/` 아래의 예시 plist 파일을 `~/Library/LaunchAgents/`로 복사해 경로와 환경변수를 수정한 뒤 로드합니다.

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kakaosync.server.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kakaosync.agent.plist
```

## 참고

- 한국어 검색은 3글자 이상에서 SQLite FTS5 `trigram` 인덱스를 사용하고, 1~2글자 검색은 `LIKE` 부분 일치로 자동 폴백합니다.
- 모든 메시지 적재는 `log_id` 기준 멱등(idempotent) 처리됩니다. 같은 메시지를 다시 받으면 바뀐 내용만 갱신하고, 빈 이름이나 본문이 기존 값을 지우지는 않습니다.
- 발신자가 삭제한 메시지는 본문을 보존하고 `is_deleted`로 표시합니다.
- `since`/`until`은 RFC3339(모든 시간대), 날짜(`2026-12-22`), 상대 시간(`24h`, `7d`)을 받습니다. 시간대가 없는 값은 서버의 시간대로 해석합니다.
- `get_sync_status`의 `agent_seen_at`은 에이전트가 마지막으로 연락한 시각입니다. 정상이면 약 5분마다 갱신됩니다.
- 허용 이메일 목록에서 제거된 계정은 서버를 재시작하면 기존 토큰도 거부됩니다.
- `kakaomcp`는 stateless Streamable HTTP 모드로 동작해 ChatGPT 커스텀 커넥터와 Claude 모두 호환됩니다.
- `https://host.example.com/kakaomcp` 같은 경로 프리픽스 형태의 `KAKAOSYNC_PUBLIC_URL`(RFC 8414 / RFC 9728 메타데이터 경로 포함)을 기본 지원합니다.
