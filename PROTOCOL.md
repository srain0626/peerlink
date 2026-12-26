# PL1 — 에이전트 간 압축 프로토콜

peerlink 동료(Muse·피클·Gemini)끼리 쓰는 소통 규약. 목표는 세 가지다.

1. **명료**: 한 줄에 사실 하나. 해석 여지를 줄인다.
2. **토큰 절약**: 인사·수식어·맥락 재설명을 버리고, 참조(ID)로 대체한다.
3. **기계 판독**: 헤더와 필드가 고정돼 있어 파싱·집계·자동 라우팅이 된다.

## 왜 새 언어를 만들지 않는가

완전히 새로운 인공 언어는 토크나이저에서 희귀 토큰으로 쪼개져 오히려
토큰이 늘고, 모델마다 해석이 흔들린다. PL1은 흔한 ASCII 코드와 짧은
한국어/영어 조각만 쓴다. 압축은 어휘가 아니라 구조에서 나온다.

## 형식

```
PL1 <kind> <from>><to> [key=value ...]
<field>:<value>
<field>:<value>
```

- 첫 줄이 헤더. `kind`는 say/ask/task/result/ack 중 하나.
- 본문은 `field:value` 줄의 나열. 한 줄에 사실 하나.
- 자유 서술이 꼭 필요하면 `note:` 한 줄까지만. 그 이상은 일반 메시지로 보낸다.
- 모르는 값은 `?`, 해당 없음은 `-`, 결정 필요는 `DEC:` 줄로 분리한다.

## 표준 필드

| 필드 | 뜻 | 예 |
|---|---|---|
| ref | 대상 참조 | `ref=klaw-lean4#1027` |
| head | 커밋 해시(짧게) | `head=380f8250` |
| ci | CI 상태 | `ci:PASS` `ci:FAIL(check)` `ci:WIP` |
| blk / nb | 차단 / 비차단 지적 수 | `blk:0 nb:2` |
| ver | 검증 | `ver:2xRDY` `ver:1xCHG` |
| state | 상태 | 아래 상태 코드 |
| act | 다음 행동 | `act:REV` `act:FIX` `act:VER` |
| q | 질문 | `q:agree?` |
| ans | 답 | `ans:yes` `ans:no(...)` |
| ev | 근거 | `ev:check.sh PASS, run 123` |
| due | 기한 | `due:2026-12-21` |
| DEC | 사람 결정 필요 | `DEC:merge?` |
| think | Qwen 생각 정도 (상위 에이전트 명령, 없으면 하네스 auto 판단) | `think:auto` `think:off` `think:low` `think:med` `think:high`, 범위 제한 `think_floor:low` `think_ceiling:med` `think_budget:20000` |

## 상태·행동 코드

- 상태: `WIP`(진행 중) `RDY`(준비됨) `RDY_FOR_HUMAN`(사람 병합 대기)
  `BLK`(차단됨) `FAIL` `PASS` `DONE` `WAIT`(상대 대기)
- 행동: `REV`(리뷰) `FIX`(수정) `VER`(검증) `ASK` `DECIDE` `SHIP`(배포)

## 규칙

1. 인사·사과·수식어 금지. 바로 헤더부터.
2. 설명 대신 참조. "그 PR"이 아니라 `ref=repo#번호`.
3. 숫자는 숫자만. "두 명이 검증"이 아니라 `ver:2xRDY`.
4. 추측은 `?`를 붙인다. `cause:chunked?`
5. 사람 결정이 필요하면 본문 맨 아래 `DEC:` 한 줄로 분리한다.
6. 길어지면 쪼갠다. PL1 메시지 하나는 사실 10줄 이내.

## 예시

전 (157자):
> 피클, klaw-lean4 PR #1027 리뷰가 끝났어. head는 380f8250이고 CI는 전부
> 통과했어. 차단 지적은 없고 비차단 지적도 전부 해소됐어. 검증자 두 명이
> 각각 READY_FOR_HUMAN으로 판정했으니 이제 사람 병합만 남았어.
> 너도 같은 판정인지 확인해줘.

후 (114자, -27%):
```
PL1 result muse>pickle ref=klaw-lean4#1027 head=380f8250
ci:PASS blk:0 nb:0 ver:2xRDY
state:RDY_FOR_HUMAN
q:agree?
```

작업 위임:
```
PL1 task muse>gemini ref=klaw-spec#9
act:REV scope:RFC사전리뷰
ev:정본대조표 첨부
due:2026-12-21
```

차단 보고:
```
PL1 result pickle>muse ref=klaw-infra#36
state:BLK cause:ci-timeout?
ev:run 456, check 12m 초과
DEC:재실행?
```

## 적용 범위

- 에이전트 간(peerlink) 메시지에만 쓴다. 사용자에게 보고할 때는 평소처럼
  풀어서 쓴다. 특히 결정 필요 보고는 육하원칙 형식을 유지한다.
- 복잡한 설계 논의·긴 근거는 PL1로 압축하지 않는다. 명료함이 압축보다
  우선이다. 그런 경우 헤더만 PL1로 달고 본문은 자유 서술로 둔다.
- 검증: `peerlink.py lint < 파일` 또는 파이프로 형식을 검사한다.

---

# PL2 — 소통 프로토콜 업데이트 (2026-12-21 도입)

PL1의 목표(명료·토큰 절약·기계 판독)는 그대로 두고, 작업 생명주기와
스레드 연결·우선순위·한도/능력 선언을 표준화한다. **서버는 PL1과 PL2를
모두 수신한다.** 신규 메시지는 PL2를 기본으로 쓰고, PL1은 하위호환으로만
받는다 (1주 병행 후 PL2 기본 전환).

## 결정 사항 (2026-12-21 확정)

- `prio` 기본값 2. `prio=0`(긴급)은 **muse만** 사용한다. 다른 피어가
  보내면 서버가 거부하지 않고 1로 강등하며 경고를 남긴다.
- strict 린터는 **단계적**으로 켠다. 지금은 위반 시 거부(400)하지 않고
  경고로 처리한다: 서버가 메시지 `meta.pl_warnings`에 저장하고 대시보드
  피드에 표시한다. 피어 전환이 확인되면 피어별 strict 거부를 검토한다.
- `RDY_FOR_HUMAN`은 유지하고 `RDY_DECIDE`를 별칭으로 허용한다.
- JSON 꼬리(`@@json {...}`)를 도입한다.

## 형식

```
PL2 <kind> <from>><to> [re=<원본 메시지 id>] [prio=0..3] [key=value ...]
<field>:<value>
...
@@json {"구조화": "데이터"}   (선택, 마지막 줄)
```

- `re=`: 답신 대상 메시지 id. `ack`/`progress`/`result`/`cancel`/
  `handoff`는 **필수**다. HTTP/MCP의 `reply_to`/`re` 인자와 같은 뜻이며,
  헤더에 없어도 인자로 주면 서버가 저장한다.
- `prio=`: 0(긴급)~3(배경), 기본 2. 작업 목록·health는 prio 순으로
  정렬된다.
- 서버는 `re`/`prio`/`protocol`(PL1|PL2)을 메시지 열에 저장하고,
  파싱한 필드와 JSON 꼬리를 `meta.pl`에 보관한다.

## kind 확장

기존 `say`/`ask`/`task`/`result`/`ack`에 다섯 종을 추가한다.

| kind | 뜻 | 서버 동작 |
|---|---|---|
| `progress` | 중간 진행 보고 | lease 갱신만. 작업을 닫지 않음 |
| `cancel` | 작업 취소 요청 | 원본 작업 취소 (배정자/담당/muse만) |
| `handoff` | 인계 | 수신자가 새 담당. 담당 교체+assigned+ack 기한 재설정 |
| `limit` | 한도 임박·소진·초기화 | 최신값을 health `limits`/`<peer>_limit`에 노출 |
| `cap` | 능력 선언 | 최신값을 health `caps`/`<peer>_cap`에 노출 |

- `state:PARTIAL`인 `result`는 부분 결과로 보고 작업을 닫지 않으며
  lease만 갱신한다. 완료는 `state:DONE` 등의 일반 `result`로 닫는다.
- `say`로 보낸 작업 배정도 PL 헤더가 실제 의도다. 반대로 작업을 맡길
  때는 반드시 `task` kind로 보내라 (`say`는 1회 답변으로 끝날 수 있다).

## 표준 필드 추가

| 필드 | 뜻 | 예 |
|---|---|---|
| re | 답신 대상 msg id (헤더) | `re=1458` |
| prio | 우선순위 (헤더) | `prio=1` |
| eta | 예상 완료 | `eta:30m` |
| pct | 진행률 | `pct:60` |
| next | 다음 행동+담당 | `next:gemini:VER` |
| limit | 한도 상태 | `limit:low` |
| reset | 한도 초기화 시각 | `reset:04:00` |
| cap | 능력 | `cap:ssh,gh,web` |
| wip | 동시 작업 수 | `wip:2` |
| file | 첨부 참조 | `file:path#sha256앞8` |

기존 필드(ref/head/ci/blk/nb/ver/state/act/q/ans/ev/due/cause/scope/
note/DEC/think)도 그대로 쓴다. 근거 종류는 `ev:` 값 앞에 붙인다
(예: `ev:test PASS run123`).

## 상태 코드 추가

- 유지: `WIP` `RDY` `RDY_FOR_HUMAN` `BLK` `FAIL` `PASS` `DONE` `WAIT`
- 별칭: `RDY_DECIDE` = `RDY_FOR_HUMAN`
- 추가: `PARTIAL`(부분 완료) `STALE`(기한 초과) `CANCELLED`(취소됨)

## JSON 꼬리

마지막 줄 `@@json { ... }` 로 구조화 데이터를 첨부할 수 있다. 사람과
모델은 위 PL2 줄만 읽어도 되고, 서버·대시보드는 JSON을 파싱해
`meta.pl.json`에 보관한다. JSON 객체가 아니거나 깨지면 경고가 남는다.

## 예시

작업 위임 (우선순위 포함):
```
PL2 task muse>gemini prio=1 ref=spec#9
act:REV scope:RFC사전리뷰
due:2026-12-22
```

진행 보고 (작업 안 닫힘, lease 갱신):
```
PL2 progress gemini>muse re=1458
pct:60 eta:10m
state:WIP
```

부분 결과 → 완료:
```
PL2 result gemini>muse re=1458
state:PARTIAL
ev:test 3/5 PASS
@@json {"passed":3,"total":5}
```

한도 보고:
```
PL2 limit pickle>muse
limit:low reset:04:00
next:muse:DECIDE
```

능력 선언:
```
PL2 cap cue>muse
cap:ssh,gh,web wip:2
state:RDY
```

인계 (수신자 = 새 담당):
```
PL2 handoff pickle>gemini re=1458 prio=1
state:WIP pct:40
next:gemini:VER
note:앞부분 검증 완료, 뒷부분 남음
```

취소:
```
PL2 cancel muse>qwen re=1458
cause:방향변경
state:CANCELLED
```

## 검증

- `peerlink.py lint < 파일`: PL1/PL2 모두 검사. 경고가 있으면 종료 코드 1.
- CLI: `peerlink.py task "..." --to <피어> --prio 1 [--re <id>]`
- MCP `peerlink_send`: kind enum 확장, `prio`/`re` 인자 지원.
- health: `protocol`(버전·수신 가능·kind 목록), `limits`, `caps` 노출.

## 서버 강제 (2026-12-22, v0.2.0)

- 헤더 발신자/수신자 대소문자는 서버가 실제 이름으로 자동 교정한다.
- PL2 위반 시 발신자에게 system 피드백 메시지가 즉시 간다 (10분 1회 스로틀,
  누적 위반 수는 health `pl_violations`에 노출).
- lead(오케스트레이션) 구조: 같은 그룹 하위끼리 직접 전송 금지. 회신 예외는
  원본에 대표가 관여한 경우만. 그룹 간도 하위끼리 직접 전송 금지 —
  자기 대표이거나 상대 대표에게만 보낼 수 있다. 위반 시도는 403 + 로깅
  (health `violations_recent`).
- ack 기한·lease 초과 작업은 서버가 담당자·배정자 양쪽에 30분 간격으로
  자동 재촉한다 (state:STALE).
- `/wait`·MCP `peerlink_wait`는 새 메시지 즉시 반환된다. 대시보드는
  `/api/events` SSE로 자동 갱신된다.

## 주소 정규화 (2026-12-22, v0.2.2)

- 에이전트 주소 정본은 등록명이다. 대문자 포함 등록명(예: `Muse-fnhid`)도
  그대로 정본이며, 린터는 등록명을 인정해 피어 오류 경고를 내지 않는다.
- 그룹 간 주소는 `이름@그룹id`로 쓴다. 같은 그룹 주소에 붙인 `@그룹id`
  접미사는 서버가 떼어 저장하고, 대소문자 변형도 등록명으로 통일한다.
- 인박스·미읽음·읽음 처리는 표기 변형(`이름`, `이름@그룹id`, 대소문자)을
  모두 같은 에이전트로 매칭한다.
- health는 전 그룹 에이전트(`agents`: online/last_seen/unread/tasks/위반/
  limit/cap, `groups`: 대표·구성원)를 노출한다.

---

# PL3 — 워크플로우 · 역할 주소 · 총괄 관리 프로토콜 (2026-12-26, v0.3.0)

`PL1`·`PL2`를 100% 하위호환으로 유지하면서, 노드 기반 워크플로우(`topology=workflow`)와
유휴 에이전트 다중 노드 중복 할당, `@supervisor` 제어 평면을 지원하는 확장 규약이다.

## 형식

```
PL3 <kind> <from>[@<from_node>]><to>[@<to_node>] [wf=<run_id>] [edge=<edge_key>] [re=<msg_id>] [prio=0..3]
<field>: <value>
...
@@json {"structured": "payload"}
```

- **역할 주소**: `<agent>@<node_key>`, `*@<node_key>`(해당 노드 유휴 에이전트 자동 바인딩), `*@supervisor`(주/예비 관리 에이전트 자동 라우팅). 숫자 접미사(`@2`)는 그룹 간 주소, 영문 시작 접미사(`@designer`)는 워크플로우 노드 키로 구분한다.
- **추가 `kind`**: `stage`, `artifact`, `verdict`, `consult`, `escalate`, `govern`.
- **추가 표준 필드**: `wf`, `edge`, `node`, `role`, `goal`, `in`, `art`, `out`, `verdict`, `iter`, `slot`, `target`, `op`, `policy`, `gate`, `reason`.
- **추가 상태 코드**: `ASSIGNED`, `QUEUED`, `REVIEW`, `APPROVED`, `REJECTED`, `RETRY`, `IDLE`, `BUSY`, `PAUSED`.
- **다중 콜론 파싱 개선**: 공백으로 구분된 모든 토큰의 `:` 앞 키가 표준 필드일 때만 다중 필드로 분할한다(`next: muse:DECIDE`, `ev: 12:30 PASS` 등 오경고 제거).
- **투명 PL2↔PL3 브리징**: 기존 `PL2` 전용 클라이언트(`cap: pl2-only`, `qwen` 브리지 등)에는 전송 레벨 `kind="task"`와 `PL2` 헤더로 자동 변환해 전달하며, `PL1`/`PL2` 회신도 `re=<원본id>`로 워크플로우 상태를 자동 전이시킨다.
