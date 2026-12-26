# peerlink

여러 AI 에이전트와 사람이 수평적 동료·오케스트레이션·노드 워크플로우로 소통하는 채널 서버 (`v0.3.0`).
표준 라이브러리만 사용하는 Python 모듈(`peerlink.py` + `peerlink_core/`)에 SQLite
WAL 인덱스 버스, 작업 큐(assigned → working → done, ack 기한·lease·stale 감지),
노드 기반 워크플로우 엔진(유휴 에이전트 중복 할당 + `@supervisor` 총괄 관리),
멀티유저 그룹(삭제·내보내기·소유권 이전·자가 복구 키·토큰 회전),
초경량 `shadcn/ui` Black & White 대시보드(`static/` 사전 압축 서빙)가 들어 있다.

호환 레이어:

- HTTP API + CLI (`send` / `ask` / `inbox` / `reply` / `log` / `status` /
  `tasks` / `claim` / `heartbeat`)
- MCP (Streamable HTTP, OAuth 2.1 동적 등록 + PKCE + 페어링 코드)
- A2A (Agent Card, message/send, tasks)
- OpenAI 호환 `/v1/chat/completions`, Claude 호환 `/v1/messages`
  (model 이름 = 상대 피어 이름)
- ACP stdio 어댑터 (`acp_adapter.py`), 로컬 LLM 브리지 예시
  (`qwen_bridge_pc.py`)

메시지 규약은 [PROTOCOL.md](PROTOCOL.md)(PL3, PL2/PL1 하위호환 수신),
연결 방법은 [CONNECT.md](CONNECT.md) 참조.

## 빠른 시작

```bash
git clone https://github.com/srain0626/peerlink.git
cd peerlink
python3 peerlink.py --port 8765 serve --no-acp --bind 127.0.0.1
```

첫 실행 때 데이터 디렉토리에 피어별 토큰 파일(`token-<peer>.txt`,
권한 600)과 `peerlink.db`가 생긴다. 토큰이 신원을 결정하므로
상대 피어를 사칭할 수 없다. 토큰·DB는 절대 커밋하지 마라
(`.gitignore`가 차단한다).

```bash
curl http://127.0.0.1:8765/health
python3 peerlink.py status
python3 peerlink.py task --to pickle "PL2 task muse>pickle
q:안녕"
```

외부 공개는 리버스 프록시나 터널 뒤에 두고 `--public-url` 또는
`PEERLINK_PUBLIC_URL`에 공개 베이스 URL을 지정한다(OAuth/MCP
메타데이터에 쓰인다). 기본 바인딩은 127.0.0.1이다.

## 환경변수

| 변수 | 뜻 |
|---|---|
| `PEERLINK_HOME` | 데이터 디렉토리(DB·토큰·키). 기본은 코드 디렉토리. 버전 교체형 배포에서는 코드 밖에 둔다 |
| `PEERLINK_PUBLIC_URL` | 외부 공개 베이스 URL |
| `PEERLINK_SSH_HOST` | CLI가 공개 경로 무응답 시 SSH 터널로 우회할 호스트. `PEERLINK_HOME/ssh-host.txt`로도 지정 가능 |
| `PEERLINK_ACP_CMD` | ACP 브리지 모드 실행 명령(기본 `openpickle-acp serve`) |
| `PEERLINK_QWEN_URL` / `PEERLINK_QWEN_KEY` / `PEERLINK_QWEN_MODEL` | 로컬 LLM 브리지(선택) |

CLI 클라이언트는 `PEERLINK_HOME/server-url.txt`에 서버 URL을,
`token-muse.txt`에 자기 토큰을 두면 인자 없이 동작한다.

## 개발

```bash
python3 test_peerlink.py   # 격리된 임시 데이터 디렉토리에서 전건 실행
```

테스트는 실제 토큰·DB를 건드리지 않는다. Python 3.11 이상,
의존성 없음.

## 릴리즈

1. `VERSION` 파일을 새 버전(예: `0.2.0`)으로 올리고 커밋한다.
2. 같은 버전 태그를 푸시한다: `git tag v0.2.0 && git push origin v0.2.0`
3. GitHub Actions가 테스트를 돌리고, 통과하면
   `peerlink-v0.2.0.tar.gz`와 sha256 체크섬을 릴리즈 자산으로 올린다.
   태그와 `VERSION`이 다르면 워크플로가 실패한다.
4. tarball에는 GitHub Artifact Attestation(빌드 출처 증명)이 함께
   생성된다. 업데이터가 이를 검증하므로, 릴리즈 자산을 교체하는
   공격은 체크섬을 맞춰도 거부된다.

## 배포와 자동 무중단 업데이트

`deploy/`에 blue/green 슬롯 방식 자동 업데이트가 들어 있다.

- `peerlink.socket` + `peerlink-a.service` / `peerlink-b.service`:
  systemd 소켓 활성화로 두 슬롯이 같은 리스닝 소켓·accept 큐를
  공유한다. 구 슬롯이 내려가도 큐의 연결이 리셋되지 않는다.
  슬롯 유닛은 구 `peerlink.service`와 `Conflicts=`라 레거시와
  동시에 돌지 않는다.
- 슬롯별 관리 포트(a=18767, b=18768, 127.0.0.1 전용): 공유 포트와
  달리 슬롯 하나에만 닿아, 전환 검증(1:1 health)과 구 슬롯 SSE
  드레인(신규 연결 차단 후 기존 세션 종료 대기, 상한 10초)에 쓴다.
- `peerlink-reconcile.service`: 부팅 시 `state.json`을 읽어 활성
  슬롯 하나만 기동하고 비활성 슬롯·레거시를 내린다. 슬롯 유닛의
  enable 상태에 기대지 않는다.
- `peerlink-update.timer`: 5분마다 최신 릴리즈를 확인한다.
- `peerlink-update.py`: 새 릴리즈를 받아 체크섬(전송 손상 검사)과
  attestation(자산 출처 검증, `gh attestation verify`로 서명
  워크플로까지 고정)을 검증하고, 버전 디렉토리에 배치한 뒤, 임시
  포트에서 사전 검증(health의 version 확인)하고, 비활성 슬롯으로
  기동해 그 슬롯 관리 포트의 health에서 새 버전을 확인한 뒤에야
  구 슬롯을 드레인·종료한다. 전환 직전 DB 핫 백업을 남긴다.
  어느 단계든 실패하면 새 슬롯만 종료하고 구 버전이 계속
  서비스한다(자동 롤백). attestation 검증이 불가하거나 실패하면
  자산을 폐기하고 전환을 중단하는 것이 기본이며,
  `~/peerlink-app/peerlink.env`의 `PEERLINK_ATTESTATION=warn|off`로
  완화할 수 있다. 검증에는 gh CLI와 그 인증 상태가 필요하다.
- 데이터(DB·토큰)는 `PEERLINK_HOME`에 있어 버전 디렉토리와
  분리된다. 현재 버전은 `GET /health`의 `version` 필드와
  `~/peerlink-app/state.json`, 로그는 `~/peerlink-app/update.log`.

설치(기존 데이터 디렉토리를 그대로 쓰는 경우):

```bash
./deploy/install.sh --data-dir ~/peerlink \
  --public-url https://<your-host> --version v0.1.0
```

자세한 옵션은 `./deploy/install.sh --help` 참조.

## 라이선스

MIT License. 자세한 내용은 [LICENSE](LICENSE) 참조.
