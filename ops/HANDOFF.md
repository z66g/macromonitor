# 작업 인계 노트 (새 세션 시작용)

마지막 갱신: 2026-11-30 (밸브 배관·텔레그램 인포그래픽·ICI 수집·GEOMAP 연동) · 구조·원칙은 [CLAUDE.md](../CLAUDE.md)가 기준이고, 이 파일은 **무엇을 왜 바꿨는지와 지금 열려 있는 일**만 적는다.

## 새 세션에서 시작하는 법
1. `~/macromonitor`에서 새 세션을 연다 → CLAUDE.md는 자동으로 읽힌다.
2. 첫 메시지 예: `ops/HANDOFF.md 읽고 현재 상태 확인한 다음 ___ 해줘`
3. 상태 점검이 필요하면: `data/health.json`, [이슈 라벨 health](https://github.com/z66g/macromonitor/issues?q=label%3Ahealth), 최근 Actions 실행.

## 2026-11-16 데일리 리포트 누락 대응
- 원인: `daily-facts.yml`의 GitHub schedule(21:20 UTC)이 실행되지 않음 → 팩트시트 없음 → 21:40 리포트 에이전트가 할 일 없이 종료.
  같은 날 다른 schedule도 2~3시간 지연·누락(경매 20:20 누락, 헬스체크 3.5시간 지연). cron-job.org dispatch 작업은 정시.
- 조치: cron-job.org `daily-facts` dispatch(주) + schedule 백업 2개, 에이전트 80분 대기, 팩트시트 덮어쓰기 방지,
  `daily-report.yml` watchdog(재실행+이슈), 헬스체크 항목. 11/16 세션은 수동 dispatch 후 작성.
- **열린 일(소유자)**: cron-job.org에 `daily-facts` 작업 추가, 리포트 예약작업 cron에 두 번째 시각 추가 (CLAUDE.md 데일리 절).

## 2026-11 전체 점검·개편 (커밋 a555036 ~ 356a0e4)
**보안·사용자 간 충돌 차단 (bc9120f)**
- 인증 없는 쓰기/디버그 라우트 제거: `/qra-trigger·apply·dismiss·preview·debug`, `/news-trans-flush`, `/ofr`, `/h41`, `/ici-raw` 등.
  방문자 한 명이 QRA 값을 바꾸거나 캐시를 지우던 문제 해소.
- `/fred`는 허용 시리즈만, `/news-digest-send`는 KST 06·21시 ±20분 슬롯당 1회.
- innerHTML에 들어가는 외부/LLM 텍스트 `escH()`·`safeUrl()` 처리.
- KV 쓰기 검증(`KV_VALIDATORS`)으로 빈 결과가 정상 캐시를 덮지 않게 함.

**정확성 (bc9120f, fb15acb)**
- 유동성 예측모델: QRA를 분기별로 저장하고 실행 시점에 현재 분기 선택(`normalizeQra`), 주간 순차입 상·하한, QT = 총자산 13주 평균 감소분.
- 부채구조 '기타'에서 WDTGAL 제거(TGA 이중계산).
- NL 모멘텀: 주 단위 기준점, DTS 결측 시 H.4.1 TGA 대체.
- 캘린더 FRED release ID 교정(JOLTS 192, GDP 53, 소매 9 등), 2027 FOMC 일정, FOMC 의사록 = 회의 +21일.
- `/h41-history`: 실제 발표일(`releaseDates.json`) + 발표분별 영구 캐시 → 52주 조회 1초대.
- 사이트: 패널 상호 배타(`closeOtherPanels`), 경매 N 뱃지 키 `cusip|경매일`, fetch 타임아웃, 탭 재시도 버튼, 데이터 없음 = 회색 'n'.

**Cron (a555036)**
- Cloudflare 무료 플랜은 **계정 전체 cron 5개** → 1개(`5,15,25,35,45,55 * * * *`)로 통합, `CRON_JOBS` 표로 분 단위 분기.
- `CRON` 상수와 `wrangler.toml` 불일치로 2026-05~11 작업이 조용히 멈췄던 회귀 → 상수 하나로 통일.

**LLM 작업의 클라우드 예약작업 전환 (90c6a4a, 75cc5a2)**
- 원칙: LLM은 `data/*.json` 하나만 쓰고, 검증·반영·발송은 Actions 스크립트가 한다.
- 국채경매 분석 / QRA 감지 / 헬스체크 진단 → Claude 클라우드 예약작업 (CLAUDE.md 표 참고).
- 뉴스 번역·다이제스트는 **Gemini 유지** (사용자 결정).
- 클라우드 세션은 treasury.gov·treasurydirect.gov·Worker 도메인에 접속 불가 →
  QRA 원문은 `fetch-qra-source.yml`이 `data/qra_source.json`에 저장, 헬스체크는 `health-check.yml`(Actions)이 직접 실행.
- 실측 검증(2026-11-13): 경매 3건 tail 반영·텔레그램 발송, QRA 11/2 발표(Q4 618/850, 2027Q1 800/1000) 반영, 헬스체크 이슈 자동화 동작.

## 정리 (2026-11-13)
- 미사용 파일 삭제: `auction_test.html`, `favicon*.svg`(사이트는 PNG 아이콘 사용), `package.json`/`package-lock.json`(미사용 xlsx 의존성), 미추적 `AGENTS.md`·`.claude/launch.json`.

## 상태 점검 (2026-11-13 07:40 UTC)
- main = `031df06`, 최근 Actions 전부 성공(번역·다이제스트·Pages·QRA Apply·경매 병합·Health Check). 열린 이슈는 #1 하나.
- `data/health.json`(03:39Z): Actions 실패 1건 외 15개 항목 모두 ok.

## 데이터 로딩 구조 개편 (2026-11-13)
증상: 메뉴를 눌렀을 때 일부 칸이 비고 새로고침해야 채워짐.
원인: 첫 화면 T0만 Yahoo 요청 ~40건(종목별 시세·차트), T1 ~25건이 동시에 나가 Yahoo가 일부를 429로 거절 →
그 칸은 빈 채로 '로드 완료' 처리, 재시도 없음. 새로고침 땐 엣지 캐시에 남은 것만 다시 받아 채워짐.
- **Worker 시세 스냅샷**: cron이 33종목 3개월 일봉을 동시 4건씩 받아 `market_snap_v1`에 저장 → `/market` 1건으로 제공.
  종목별 실패 시 직전 값 유지, 전부 실패면 KV 유지, 값 그대로면 1시간에 한 번만 쓰기. 시세는 최대 10~20분(갱신 시각 ~30분) 지연 — 사용자 승인.
- **T4 온체인**: 1시간 캐시 만료 후 첫 방문자가 DefiLlama·CoinGecko 14건을 기다리던 구조 → cron :35 매시 갱신, TTL 3h, 빈 결과 검증.
- **ICI MMF 수신 실패**: `/ici`가 방문자마다 ici.org를 스크래핑 → ICI가 거절하면 KV 이력이 있어도 `error` 응답. `/ici`는 이제 KV 누적 이력만 읽음(`iciFromKv`), 스크래핑은 cron(갱신 시각 :45)만.
- **T4 스테이블코인 $0B**: CoinGecko가 Worker IP를 거절 → DefiLlama `stablecoincharts`(USDT 1·USDC 2) 우선, CoinGecko 대체.
  패널별(스테이블·RWA·ETF)로 실패 시 직전 정상 값 유지(`stale: true`, 화면에 "직전 값" 표시) — `refreshOnchain()`.
- **프론트**: `fetchT`에 재시도(네트워크·429·5xx 2회, 타임아웃 1회)·동시 6건 제한. S1은 5단계 순차 → 한 번에 병렬.
  `/ici`·`/liq-tower` 공유(`sharedFetch`). 일부 빠진 섹션은 6·12초 뒤 조용히 자동 재로드, 탭 재진입 때도 다시.
- **브라우저 직접 호출 정리**: CoinGecko(BTC) → 스냅샷 BTC-USD, DefiLlama 수 MB 원본 → Worker 데이터 사용,
  미사용 `fetchTreasuryDts` 삭제. NY Fed·OFR은 브라우저 유지(OFR 서버사이드 403) + 재시도.
- 헬스체크에 '시세 스냅샷' 항목(저장 3h 초과 또는 6h 넘은 종목 20% 초과 시 warn).
- 검증: 모의 Yahoo로 Worker cron 시뮬레이션, Playwright + 모의 Worker로 정상/스냅샷 없음/일시 503/지속 실패 시나리오.
  **실제 Yahoo·Worker로는 이 세션에서 접속 불가해 시험 못 함** → 배포 후 아래 '지켜볼 것' 확인.

## QRA UI·Worker 정리 (2026-11-13)
- QRA 안내 배너: 화면 하단 고정(min-width 480px → 모바일 잘림, PC에선 눈에 안 띔) → 탭 바로 아래 본문 흐름 안 카드, 반응형.
- 유동성 패널 QRA 카드: 🤖 호버 말풍선(접이식 섹션 overflow:hidden에 잘림, 터치 기기에선 안 열림) → 카드 아래 캡션 상시 표시.
- Worker 미사용 코드 약 800줄 삭제: Gemini QRA 추출·웹 적용/해제/디버그·`checkNewQra`, `qra_pending_v1`,
  Gemini 번역·Haiku 다이제스트 생성, 디버그 함수(`calendarDebug`·`liqTowerDebug`·`newsTransDebug` 등), 폐기된 OFR 대체·DBnomics.
  호출 그래프로 export(fetch·scheduled)에서 도달 불가한 함수만 골라 삭제. `/qra-status`는 이제 `{active}`만.

## 데일리 시황 리포트 (2026-11-14 착수)
사용자 결정: 텔레그램 요약 + 사이트 아카이브, 기존 19:30 데일리 마켓 텔레그램은 새 리포트 가동 시 삭제, 구독자용이지만 약간 공격적 해석 허용,
Opus 5.5 작성, **과거 유사 국면과 그때 대응별 결과 제공**, **뉴스 보고 사고파는 이분법적(개미식) 해석 절대 금지**.
- 1단계 완료: `scripts/build_daily_facts.py` + `daily-facts.yml`(현재 수동 실행만, 2단계 가동 때 schedule `20 21 * * 1-5`)
  → `data/daily/<세션일>/facts.json`: 시장 32종(Yahoo 20년 일봉)·금리·배관·이벤트·이상 신호(1일/5일 z, 이평 돌파, 52주 극단·근접,
  레벨 돌파, 섹터 격차, 주도주 이탈, SOFR−IORB, SRF, 스프레드)·과거 유사 국면(군집당 1개, 최대 4개: 이후 1/5/20/60일 경로,
  대응별 결과 = 보유/다음날 매도/다음날 추가/5일 대기 후 진입, 최대 역행, 대표 사례 날짜)
- 시험 실행: `workflow_dispatch commit=false` → 로그의 `FACTS_JSON` 줄 (아티팩트 호스트는 클라우드 세션에서 차단)
- 2단계 완료(2026-11-14): 지침·검증(자리표시자 방식)·`report.html`·텔레그램(off)·예약작업 'MacroMonitor 데일리 리포트'(Opus, 21:40 UTC 평일)
  - 처음엔 '팩트시트 숫자와 근접하면 통과' 방식이었으나 조작 숫자(−7.3%)가 우연히 통과 → 숫자는 자리표시자로만 쓰게 바꿈
- [ ] 예약작업에 저장소(z66g/macromonitor) 연결 — 사용자가 routines UI에서 (API로 만든 예약작업은 저장소가 비어 있음)
- [x] 텔레그램 발송 켬(2026-11-14, 사용자 요청) · `daily-market-telegram.yml` 삭제 — 첫 발송은 11/17(화) 06:40 KST 리포트
- [x] cron-job.org의 `daily-market` dispatch 작업 삭제 (2026-11-14 사용자)

## 이벤트 캘린더 결과 (2026-11-14)
- 캘린더 이벤트에 실제·예상·이전치 + 한 줄 해석 표시. 구조는 CLAUDE.md '이벤트 결과' (국채경매 분석과 같은 패턴: 에이전트 → 검증 스크립트 → 게시).
- 사용자 결정: 캘린더 전체 지표, 사이트만(텔레그램 없음), Sonnet 5.5.
- 예상치(컨센서스)는 언론 집계라 FRED로 검증 불가 — 출처 URL만 남김. 실제치는 FRED 계열이 있는 지표만 공식 값 대조.
- [ ] 첫 실행(평일 16:40 UTC) 후 `data/econ_results.json`에 게시·보류·거부가 어떻게 나오는지, 거부 사유가 단위/기준기간 혼동이면 `ops/routines/econ.md` 보강.

## 사이트 전체 UI 점검 (2026-11-13)
3개 영역 감사(헤더·패널 / 상태 배지·색 / 탭 내부 버튼) → 약 55건 중 대부분 수정. 규칙은 CLAUDE.md 'UI 상태 표시 규칙'.
- 치명: 저장소 접근 예외 하나로 뉴스·경매 버튼 전체가 죽던 문제(localStorage try/catch).
- 원칙 6 위반 다수 수정: 데이터가 없는데 초록 '안정/양호/정상'으로 보이던 파이프 행·T2·T3 카드·NL 카드·타워 LED → 회색 '수신 실패'.
- 헤더 LED 규칙 통일(빈 링=확인 전), 실패가 초록으로 보이던 뉴스·경매·캘린더, 경매 N 뱃지에서 Bill 제외(거의 매일 뜨던 문제).
- 신선도: 'market' 규칙이 어제 데이터를 늘 '지연'으로 표시하던 버그, 오늘 날짜로 찍혀 지연이 감지 안 되던 키들 → 데이터 날짜.
- 탭: T3 기간 버튼이 다른 그룹 선택을 지우던 문제, SPY 토글 불일치, VIX/MOVE 재열기 시 기간 불일치, 빠른 클릭 경쟁,
  DXY 50/200DMA가 평평한 선이던 문제(2y로 실제 이동평균), 모바일 탭 바 잘림, 터치에서 안 열리던 툴팁, 재시도 버튼 통일.
- 미처리(의도적): T0~T2 영어 섹션 제목 혼용(콘텐츠 결정), Worker T2 `releasedAt`이 FRED realtime 기본값이라 늘 오늘일 가능성(미검증),
  단위 표기(wk/1d/주간) 일부 혼용.

## 이전 작업 요약 (2026-04~10)
- TGA: H.4.1 TGA 기준 주간 순차입 계산, DTS 일별 TGA 파이프라인(`fetch-dts.yml` → KV `tga_dts_v1`)을 T1·유동성 패널·텔레그램에 사용, 1일·주간 변화 동시 표시.
- 국채경매 텔레그램에서 Bills 제외. H.4.1 텔레그램 신호 방향 수정. 파비콘 = 홈 화면 아이콘 PNG.
- 인플레 히트맵 PPI를 `PPIFIS`(최종수요)로 교체. FRED `WRMFSL` 폐지 → ICI.
- KV 429 대응(쓰기 횟수 축소·변경 시에만 쓰기), 캐시 TTL을 cron 주기보다 길게.
- `asOf`(관측일)와 `releasedAt`(발표일) 분리해 신선도 판정.

## 뉴스 브리핑 텔레그램 개편 (2026-11-14)
- 문제: 12h 창이 겹쳐 같은 기사 반복(제목 완전일치로만 제거), 한 줄 의역만, 최대 30건 나열, 링크·출처 없음, **HTML 미이스케이프**(`<`·`&` 있으면 발송 전체 400 실패).
- 사용자 결정: KST 06시 유지(06 헤드라인 → 07 분석 리포트), Gemini 유지, 핵심 5~8건.
- 생성 `scripts/build_news_digest.py`(YAML 인라인 → 스크립트): 마지막 발송 이후 미발송 기사만 후보, 같은 사건 묶기, 분야·중요도·제목·시장 의미,
  숫자는 원문에 있어야 통과, 링크·출처는 원 기사에서. `news_digest_history_v1`은 더 안 씀(Worker 키 삭제, KV는 TTL로 소멸).
- 발송 Worker `sendBatchedTelegramDigest`: 분야별 묶음·이스케이프·https 링크·오늘 일정, 보낸 키 → `news_digest_state_v1`.
- 생성 워크플로에 발송 25분 전 schedule(`35 20,11 * * *`) 추가 — cron-job.org 3시간 주기와 별개.
- 배포 직후 KV의 기존 다이제스트(옛 형식)는 발송 대상에서 빠짐 → 다음 생성부터 새 형식.

## 2026-11-17 ~ 11-30 작업
- **T0 금융 배관 → 밸브 배관**(`pipeViz` 캔버스): 개도·하류 유량·물결·배압, 압력계는 구간 자체 압력. 상세는 한 번에 하나, 분기관 연결. 로딩 화면도 배관 모양(모든 탭 공통 `.tl`).
- **텔레그램 인포그래픽화**: 주간 유동성(`h41_weekly.py`), 데일리 시황(`daily_infographic.py`), 국채경매(`auction_infographic.py`) — 모두 `render_png.mjs`(Playwright+Noto CJK), 실패 시 기존 텍스트.
  뉴스 브리핑은 텍스트 유지하되 가독성 개편(번호·굵은 제목·출처 링크·50자 '자산·방향 · 이유').
- **ICI MMF 수집 교체**: ici.org가 브라우저 흉내 UA를 403으로 막음(봇 UA는 허용) → 공식 엑셀을 Actions(`fetch-ici.yml`)가 받아 KV. 누락 13주 복구(11/29).
- **신선도 휴장일 반영**: 사이트 영업일 계산에서 NYSE·채권시장 휴일 제외(`US_DATA_HOLIDAYS`, 다음 해분 연말 전 추가).
- **자매 사이트 GEOMAP**(geomap.zbbg.kr, 레포 z66g/geomap, Vercel): MacroMonitor 헤더 버튼 → 앱 안 전체 화면 패널(iframe). GEOMAP은 `vercel.json` CSP `frame-ancestors`로 MacroMonitor만 허용,
  JS iframe 탈출 코드는 부모가 macromonitor면 건너뜀(아이폰 홈 화면 앱에서 인앱 브라우저 겹침·'오프라인' 표시 원인이었음). GEOMAP 헤더 왼쪽엔 MacroMonitor 버튼(앱 안에선 숨김).
- 클라우드 세션 기본 환경에 `geomap.zbbg.kr`·`macromonitor.zbbg.kr` 허용 추가(직접 접속 확인용).

## 열려 있는 일 / 지켜볼 것
- [x] [이슈 #1](https://github.com/z66g/macromonitor/issues/1) (health): 11/13 03:02Z 배포 실패(이미 수정됨)가 24h 창에 남아 warn 유지 → `c_actions`가 이후 성공으로 복구된 실패를 제외하도록 수정(`fabb38c`), 07:43Z 수동 점검 ok로 자동 종료 확인.
- [ ] 헬스체크 진단 에이전트(23:30 UTC)는 아직 이상 상황에서 실행된 적 없음 — 첫 warn/fail 때 `diagnosis`가 이슈에 붙는지 확인.
- [ ] 다음 QRA(2027-02 초) 때 `fetch-qra-source.yml` → 에이전트 → `qra-apply.yml` 흐름이 사람 개입 없이 도는지 확인.
- [ ] 시세 스냅샷 배포 후: `/market`에 33종목이 차는지(최초 방문 시 백그라운드 생성 → 다음 :15/:25/:45/:55 cron),
  Worker 로그에 `market` 오류·'Too many subrequests' 없는지, 다음 날 헬스체크 '시세 스냅샷' ok인지.
- [ ] 뉴스 브리핑 개편 첫 발송(배포 후 첫 06:00/21:00 KST): 5~8건·분야 묶음·링크 정상인지, Actions 로그의 '제외' 사유가 과하지 않은지(숫자 검증이 너무 엄격하면 완화).
- [ ] 인포그래픽 첫 실제 발송 확인: 데일리(다음 리포트) · 경매(다음 이표채) · 주간 유동성(12/4 금 07:13 KST). 실패하면 텍스트로 나감 — Actions 로그 '인포그래픽 실패' 확인.
- [ ] ICI: 다음 발표(12/3~4) 때 `fetch-ici.yml` 예약 실행이 새 주차를 넣는지. 필요하면 cron-job.org에 `fetch-ici` dispatch 추가.
- [ ] `US_DATA_HOLIDAYS`(index.html)·`NYSE_HOLIDAYS`(daily_common.py)에 2028년분 2027년 말까지 추가.
- [ ] FOMC 하드코딩은 2027년까지 — 2027 하반기에 2028 일정 추가(헬스체크가 60일 전 경고).

## 사용자가 정한 것 (바꾸기 전에 물어볼 것)
- TGA는 FRED가 아니라 H.4.1(주간)·DTS(일별) 사용.
- 뉴스 번역·다이제스트는 Gemini(GitHub Actions) 유지.
- Anthropic API 키는 나중을 위해 Cloudflare Worker에 그대로 둠.
- 클라우드 예약작업: 경매·QRA = Opus 5.5, 헬스체크 = Sonnet 5.5, 커넥터 없음.
- 큰 점검의 최종 검수는 Opus 5.5 또는 Fable 5.2로.
- cron-job.org: `check-qra` 작업 삭제 완료(2026-11-13). 남은 작업은 `auction-results` dispatch, 뉴스 다이제스트 발송, :00/:30 GH Actions 트리거.
