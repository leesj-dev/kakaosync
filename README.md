# kakaosync

Claude나 ChatGPT에서 내 카카오톡 대화를 검색하고 읽을 수 있게 해 주는 개인용 MCP 서버입니다. macOS용 카카오톡에 저장된 메시지를 SQLite로 옮겨 두고, 허용한 Google 계정에만 읽기 전용으로 제공합니다.

연결하면 이런 요청을 할 수 있습니다.

- "오늘 온 카톡 중에 답장해야 할 것만 정리해 줘."
- "지난달에 여행 숙소 이야기한 대화를 찾아 줘."
- "동아리 단톡방에서 이번 주에 정해진 일정이 뭐야?"

## 구조

```mermaid
flowchart LR
  A["카카오톡"] --> B["kakaocli"] --> C["kakaosync"]
  C -->|"로컬 또는 사설망"| D[("kakaomcp")]
  D -->|"HTTPS, Google 로그인"| E["Claude, ChatGPT"]
```

| 프로그램 | 역할 | 실행 위치 |
|---|---|---|
| [`kakaocli`](https://github.com/leesj-dev/kakaocli) | 카카오톡의 로컬 DB에서 메시지를 읽습니다. | 카카오톡에 로그인된 Mac |
| `kakaosync` | 새 메시지와 변경된 메시지를 서버로 보냅니다. | 카카오톡에 로그인된 Mac |
| `kakaomcp` | 메시지를 저장하고 MCP로 제공합니다. | 항상 켜져 있는 컴퓨터 |

세 프로그램을 Mac 한 대에서 모두 실행해도 됩니다. 카카오톡을 쓰는 Mac을 자주 끈다면 `kakaomcp`만 다른 컴퓨터에 두고 Tailscale 같은 사설망으로 연결하세요.

## 준비물

- 카카오톡에 로그인된 Mac
- Go 1.27 이상
- [`kakaocli` 포크](https://github.com/leesj-dev/kakaocli) 0.6.0 이상. 원본 프로젝트의 `kakaocli`에는 `kakaosync`에 필요한 기능이 없습니다.
- `kakaomcp`에 연결할 HTTPS 주소(Tailscale Funnel, Cloudflare Tunnel 등)
- Google Cloud 프로젝트(로그인용 OAuth 클라이언트)

## 설치

먼저 카카오톡에 로그인된 Mac에 `kakaocli`를 설치합니다.

```bash
brew install sqlcipher
git clone https://github.com/leesj-dev/kakaocli.git
cd kakaocli
swift build -c release
mkdir -p ~/.local/bin
install -m 0755 .build/release/kakaocli ~/.local/bin/kakaocli
```

**시스템 설정 → 개인정보 보호 및 보안 → 전체 디스크 접근 권한**에서 사용하는 터미널 앱을 허용한 뒤 `kakaocli auth`를 실행합니다. 오류 없이 끝나면 메시지를 읽을 준비가 된 것입니다.

이어서 `kakaosync`와 `kakaomcp`를 설치합니다. 컴퓨터를 두 대 쓴다면 양쪽에서 모두 실행합니다. 설치 위치는 `~/.local/bin`이며, `PATH`에 포함되어 있어야 합니다.

```bash
git clone https://github.com/leesj-dev/kakaosync.git
cd kakaosync
make install
```

### 1. Google 로그인 설정

[Google Cloud Console](https://console.cloud.google.com/apis/credentials)에서 **웹 애플리케이션** 유형의 OAuth 클라이언트를 만들고, 승인된 리디렉션 URI에 다음 주소를 등록합니다.

```text
https://mcp.example.com/oauth/callback
```

`https://mcp.example.com`은 실제로 사용할 공개 주소로 바꿉니다. `https://example.com/kakaomcp`처럼 경로가 있는 주소도 쓸 수 있으며, 이때는 `https://example.com/kakaomcp/oauth/callback`을 등록합니다.

### 2. 서버 실행

```bash
mkdir -p -m 700 ~/.kakaosync

export KAKAOSYNC_INGEST_TOKEN="$(openssl rand -hex 24)"
export KAKAOSYNC_PUBLIC_URL="https://mcp.example.com"
export KAKAOSYNC_GOOGLE_CLIENT_ID="..."
export KAKAOSYNC_GOOGLE_CLIENT_SECRET="..."
export KAKAOSYNC_ALLOWED_EMAILS="you@example.com"

kakaomcp --db ~/.kakaosync/kakaosync.db
```

서버는 포트를 두 개 엽니다.

| 포트 | 용도 | 공개 범위 |
|---|---|---|
| `8787` | `kakaosync`가 메시지를 보내는 곳 | 로컬 또는 사설망 |
| `8788` | Claude와 ChatGPT가 접속하는 곳 | HTTPS 터널로 공개 |

**인터넷에는 `8788`만 공개하세요.** Tailscale Funnel을 쓴다면 다음과 같이 공개합니다.

```bash
tailscale funnel --bg 8788
```

`kakaosync`를 다른 Mac에서 실행한다면 `--ingest-addr 100.x.y.z:8787`처럼 서버의 사설망 주소를 지정합니다.

### 3. 메시지 보내기

카카오톡에 로그인된 Mac에서 실행합니다. 토큰은 서버에 설정한 값과 같아야 합니다.

```bash
export KAKAOSYNC_INGEST_TOKEN="서버와 같은 토큰"
kakaosync --server http://127.0.0.1:8787 --backfill
```

`--backfill`을 붙이면 서버가 비어 있을 때 이 Mac에 저장된 과거 메시지까지 모두 보냅니다. 이후에는 새 메시지를 몇 초 안에 전송합니다.

### 4. Claude와 ChatGPT에 연결

커스텀 커넥터를 추가할 때 다음 주소를 입력하고, 허용한 Google 계정으로 로그인합니다.

```text
https://mcp.example.com/mcp
```

### 읽을 수 있는 채팅방 제한(선택)

기본값에서는 연결한 앱이 모든 채팅방을 읽을 수 있습니다. 필요한 채팅방만 보여 주려면 서버에 채팅방 ID를 쉼표로 구분해 지정하고 `kakaomcp`를 다시 시작합니다.

```bash
export KAKAOSYNC_ALLOWED_CHATS="123456789012345678,234567890123456789"
```

ID는 `kakaocli chats --limit 200`에서 채팅방 이름 앞의 대괄호 안에 표시됩니다. 서버에 저장된 목록에서 이름으로 찾을 수도 있습니다.

```bash
sqlite3 -readonly ~/.kakaosync/kakaosync.db "SELECT id, display_name FROM chats WHERE display_name LIKE '%동아리%'"
```

[launchd로 자동 실행](#로그인할-때-자동-실행)하는 서버는 셸에서 `export`한 값을 읽지 않습니다. 이때는 `~/Library/LaunchAgents/com.kakaosync.server.plist`의 `EnvironmentVariables`에 `KAKAOSYNC_ALLOWED_CHATS`를 넣고, 다음 명령으로 다시 등록합니다. `kickstart`만으로는 바뀐 plist가 반영되지 않습니다.

```bash
launchctl bootout gui/$(id -u)/com.kakaosync.server
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kakaosync.server.plist
```

제한이 적용되면 서버 로그에 `MCP tools limited to 2 chats`처럼 기록됩니다. `MCP tools can read every chat`이 보이면 설정이 전달되지 않은 것입니다.

지정하지 않은 채팅방은 이름, 메시지, 검색 결과가 모두 MCP로 나가지 않습니다. ID를 직접 넣어 요청해도 마찬가지입니다. 새로 생긴 채팅방도 목록에 추가하기 전에는 보이지 않습니다. 숨긴 채팅방의 활동 시각이 드러나지 않도록 `get_sync_status`는 `last_synced_at`을 반환하지 않습니다. 목록에 숫자가 아닌 값이 있으면 서버가 시작되지 않습니다.

이 설정은 MCP 조회에만 적용됩니다. 동기화는 그대로 모든 채팅방을 대상으로 하므로, 서버의 DB에는 나머지 대화도 저장됩니다.

### 로그인할 때 자동 실행

[`deploy/`](deploy)에 launchd 예시가 있습니다. `.example`을 뗀 이름으로 `~/Library/LaunchAgents/`에 복사하고, 경로와 토큰을 채운 뒤 등록합니다. 로그가 저장될 `~/.kakaosync` 폴더도 있어야 합니다. 비밀값이 들어가므로 파일 권한은 `600`으로 설정하세요.

```bash
# 서버
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kakaosync.server.plist
# 카카오톡에 로그인된 Mac
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.kakaosync.agent.plist
```

## MCP 도구

| 도구 | 기능 |
|---|---|
| `list_chats` | 채팅방 목록을 최근 대화 순으로 보여 줍니다. |
| `get_messages` | 채팅방이나 기간을 지정해 메시지를 읽습니다. |
| `search_messages` | 메시지 내용을 검색합니다. |
| `get_recent_messages` | 모든 채팅방의 최근 메시지를 가져옵니다. |
| `get_sync_status` | 저장된 메시지 수와 마지막 동기화 시각을 확인합니다. |

기간은 `2026-12-22`, `7d`, `24h`, `2026-12-22T09:00:00+09:00` 형식으로 지정할 수 있습니다.

모든 도구는 읽기 전용입니다. 메시지 전송은 MCP로 제공하지 않으며, 필요하면 터미널에서 `kakaocli send`를 사용합니다.

## 문제 해결

**새 메시지가 올라오지 않을 때**

`get_sync_status`의 `agent_seen_at`을 확인합니다. 정상이라면 약 5분마다 갱신됩니다. 멈춰 있다면 `kakaosync`의 로그를 확인하세요.

**메시지나 발신자 이름이 빠졌을 때**

최근 7일간의 메시지는 `kakaosync`가 실행되는 동안 자동으로 다시 확인합니다. 그보다 오래된 메시지는 다음 명령으로 전체를 한 번 다시 보내면 채워집니다. 이미 저장된 메시지는 중복되지 않습니다.

```bash
kakaosync --server http://127.0.0.1:8787 --resync
```

**특정 계정의 접근을 막고 싶을 때**

`KAKAOSYNC_ALLOWED_EMAILS`에서 이메일을 빼고 `kakaomcp`를 다시 시작합니다. 이미 발급된 토큰도 거부됩니다.

## 개인정보

- 서버의 DB에는 대화 내용이 **암호화되지 않은 상태로** 저장됩니다. 디스크 암호화를 켜고, DB 파일과 백업을 다른 사람이 읽을 수 없게 관리하세요.
- Claude나 ChatGPT가 조회한 메시지는 해당 서비스로 전송됩니다. 일부 채팅방만 보여 주려면 `KAKAOSYNC_ALLOWED_CHATS`를 설정하세요.
- 상대방이 삭제한 메시지도 본문이 남아 있으면 그대로 보관하고, `is_deleted`로 표시합니다.
- 대화에는 다른 사람의 개인정보도 들어 있습니다. 본인 계정에만 사용하고 결과를 공유할 때 주의하세요.

## 제한 사항

- 카카오톡이 Mac에 저장한 메시지만 가져올 수 있습니다. 휴대전화에만 있는 과거 대화는 포함되지 않습니다.
- 사진, 동영상, 파일 자체는 저장하지 않습니다.
- 카카오의 공식 API를 사용하지 않으므로, 카카오톡이 업데이트되면 동작하지 않을 수 있습니다.

## 설정

전체 옵션은 `kakaomcp -h`와 `kakaosync -h`로 확인할 수 있습니다.

| 환경 변수 | 프로그램 | 설명 |
|---|---|---|
| `KAKAOSYNC_INGEST_TOKEN` | 둘 다 | 메시지를 보낼 때 쓰는 공유 토큰 |
| `KAKAOSYNC_SERVER_URL` | `kakaosync` | 서버 주소(`--server`) |
| `KAKAOCLI_BIN` | `kakaosync` | `kakaocli` 경로 |
| `KAKAOSYNC_DB` | `kakaomcp` | DB 파일 경로 |
| `KAKAOSYNC_INGEST_ADDR` | `kakaomcp` | 수신 주소. 기본값은 `127.0.0.1:8787` |
| `KAKAOSYNC_MCP_ADDR` | `kakaomcp` | MCP 주소. 기본값은 `127.0.0.1:8788` |
| `KAKAOSYNC_PUBLIC_URL` | `kakaomcp` | 공개 HTTPS 주소. 설정하면 Google 로그인이 켜집니다. |
| `KAKAOSYNC_GOOGLE_CLIENT_ID` | `kakaomcp` | Google OAuth 클라이언트 ID |
| `KAKAOSYNC_GOOGLE_CLIENT_SECRET` | `kakaomcp` | Google OAuth 클라이언트 보안 비밀 |
| `KAKAOSYNC_ALLOWED_EMAILS` | `kakaomcp` | 접근을 허용할 이메일(쉼표로 구분) |
| `KAKAOSYNC_ALLOWED_CHATS` | `kakaomcp` | MCP로 읽을 수 있는 채팅방 ID(쉼표로 구분). 기본값은 모든 채팅방 |
| `KAKAOSYNC_ALLOWED_REDIRECT_URIS` | `kakaomcp` | 허용할 OAuth 콜백 주소. 기본값은 Claude와 ChatGPT |
| `KAKAOSYNC_MCP_TOKEN` | `kakaomcp` | Google 로그인 없이 접속할 때 쓰는 고정 토큰(선택) |

## 개발

```bash
make build
make test
```
