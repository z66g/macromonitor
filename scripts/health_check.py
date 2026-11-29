"""MacroMonitor 일일 헬스체크 (결정적 단계 — LLM 없음).

'워크플로는 성공인데 실제로는 아무것도 안 하는' 고장을 잡는 데 초점:
  빈 캐시, 오래된 데이터, 스키마 변경으로 비어버린 필드, 요약이 안 붙는 경매, 멈춘 다이제스트 등.
클라우드 헬스체크 에이전트가 이 스크립트를 먼저 실행하고, 이상 항목만 원인을 조사한다.

사용: python3 scripts/health_check.py [--out data/health.json]
"""
import datetime as dt
import json
import os
import re
import sys
import urllib.request

WORKER = 'https://macrolens-worker.macrolens.workers.dev'
REPO = 'z66g/macromonitor'
NOW = dt.datetime.now(dt.timezone.utc)
TODAY = NOW.date()
checks = []


def add(name, status, detail):
    checks.append({'name': name, 'status': status, 'detail': detail})


def get(path, timeout=60):
    url = path if path.startswith('http') else WORKER + path
    headers = {'User-Agent': 'MacroMonitor-HealthCheck/1.0', 'Accept': 'application/json'}
    if 'api.github.com' in url and os.environ.get('GH_TOKEN'):
        headers['Authorization'] = f"Bearer {os.environ['GH_TOKEN']}"   # 러너 공유 IP의 비인증 한도 회피
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode('utf-8'))


def age_hours(iso):
    if not iso:
        return None
    t = dt.datetime.fromisoformat(str(iso).replace('Z', '+00:00'))
    if t.tzinfo is None:
        t = t.replace(tzinfo=dt.timezone.utc)
    return (NOW - t).total_seconds() / 3600


def age_days(date_str):
    if not date_str:
        return None
    return (TODAY - dt.date.fromisoformat(str(date_str)[:10])).days


def check(name, fn):
    try:
        fn()
    except Exception as e:  # noqa: BLE001 — 점검 자체 실패도 결과로 남긴다
        add(name, 'fail', f'점검 실패: {type(e).__name__}: {e}')


def series_lengths(o, path=''):
    if isinstance(o, dict):
        for k, v in o.items():
            if k == 'series' and isinstance(v, list):
                yield path or '(root)', len(v)
            else:
                yield from series_lengths(v, f'{path}.{k}' if path else k)


# ── Worker 캐시 / 데이터 신선도 ─────────────────────────────
def c_liq():
    d = get('/liq')
    nl = d.get('nlMomentum') or {}
    if nl.get('currentNL') is None:
        add('T1 순유동성', 'fail', f"currentNL 없음 (sources={nl.get('sources')})")
    else:
        a = age_days(nl.get('asOf'))
        add('T1 순유동성', 'ok' if a is not None and a <= 6 else 'warn',
            f"NL ${nl['currentNL']}B score {nl.get('score')}% asOf {nl.get('asOf')} · {nl.get('sources')}")
    y = (d.get('yields') or {}).get('dgs10') or {}
    a = age_days(y.get('asOf'))
    add('국채 수익률', 'ok' if a is not None and a <= 5 else 'warn', f"DGS10 {y.get('current')} asOf {y.get('asOf')}")


def c_t2():
    d = get('/t2')
    h = age_hours(d.get('_savedAt'))
    lab = (d.get('labor') or {}).get('unrate') or {}
    rel = age_days(lab.get('releasedAt'))
    st = 'ok' if h is not None and h <= 13 and rel is not None and rel <= 45 else 'warn'
    add('T2 실물경제', st, f"캐시 {h and round(h, 1)}h 전 · 실업률 {lab.get('asOf')} (발표 {lab.get('releasedAt')})")


def c_t3():
    d = get('/t3')
    empty = [p for p, n in series_lengths(d) if n == 0]
    h = age_hours(d.get('_savedAt'))
    st = 'fail' if empty else ('ok' if h is not None and h <= 13 else 'warn')
    add('T3 글로벌', st, f"빈 시리즈 {empty or '없음'} · 캐시 {h and round(h, 1)}h 전")


def c_market():
    d = get('/market')
    tk = d.get('tickers') or {}
    if not tk:
        add('시세 스냅샷', 'fail', '스냅샷 없음 — Worker cron(시세) 확인. 사이트는 종목별 실시간 경로로 대체 중')
        return
    h = age_hours(d.get('_savedAt'))
    ages = {t: age_hours(v.get('fetchedAt')) for t, v in tk.items()}
    stale = sorted(t for t, a in ages.items() if a is None or a > 6)
    # 값이 그대로면 1시간에 한 번만 기록 → 정상이어도 최대 ~1.3h. 3h 넘으면 cron이 멈춘 것
    st = 'warn' if (h is None or h > 3 or len(stale) > len(tk) // 5) else 'ok'
    add('시세 스냅샷', st, f"{len(tk)}종목 · 저장 {h and round(h, 1)}h 전 · 6h 넘은 종목 {stale or '없음'}")


def c_calendar():
    d = get('/calendar')
    ev = d.get('events') or []
    st = 'fail' if d.get('error') or not ev else 'ok'
    add('이벤트 캘린더', st, f"{len(ev)}건 · error={d.get('error')}")


def c_fomc_horizon():
    src = open('worker.js', encoding='utf-8').read()
    m = re.search(r'function fetchFomcDates\(\) \{(.*?)\n\}', src, re.S)
    dates = sorted(re.findall(r"'(\d{4}-\d{2}-\d{2})'", m.group(1))) if m else []
    left = (dt.date.fromisoformat(dates[-1]) - TODAY).days if dates else None
    st = 'ok' if left is not None and left > 60 else 'warn'
    add('FOMC 일정 하드코딩', st, f"마지막 등록일 {dates[-1] if dates else '?'} ({left}일 남음) — 60일 이내면 다음 해 일정 추가 필요")


def c_tower():
    d = get('/liq-tower')
    q = d.get('qraActive') or {}
    weeks = (d.get('vampire') or {}).get('weeks') or []
    dts = ((d.get('fed') or {}).get('tgaDts') or {}).get('latest') or {}
    a = age_days(dts.get('date'))
    add('유동성 예측모델', 'ok' if len(weeks) == 4 else 'fail', f"4주 예측 {len(weeks)}주")
    add('DTS TGA', 'ok' if a is not None and a <= 5 else 'warn', f"최신 {dts.get('date')} ${dts.get('close')}B")
    ann_age = age_days(q.get('announcement_date'))
    stale = ann_age is None or ann_age > 95          # QRA는 2·5·8·11월 분기 발표 → 95일 넘으면 새 발표 누락
    add('QRA', 'ok' if q.get('quarter_match') and not stale else 'warn',
        f"{q.get('target_quarter')} · 현재 분기 일치={q.get('quarter_match')} · 발표 {q.get('announcement_date')} ({ann_age}일 전)")


def c_news():
    d = get('/news')
    items = d.get('items') or []
    tr = sum(1 for i in items if i.get('titleKo'))
    h = age_hours(d.get('_translatedAt'))
    ratio = tr / len(items) if items else 0
    st = 'ok' if items and h is not None and h <= 2 and ratio >= 0.8 else 'warn' if items else 'fail'
    add('뉴스 수집·번역', st, f"{len(items)}건 · 번역 {tr}건 ({ratio:.0%}) · 수집 {h and round(h, 1)}h 전")


def c_digest():
    d = get('/news-digest')
    h = age_hours(d.get('generatedAt'))
    st = 'ok' if h is not None and h <= 8 else 'warn'
    add('뉴스 다이제스트', st, f"생성 {h and round(h, 1)}h 전 · {len(d.get('items') or [])}건")


def c_h41():
    d = get('/h41-history?weeks=4')
    labels = (d.get('series') or {}).get('labels') or []
    latest = dt.datetime.strptime(labels[0], '%B %d, %Y').date() if labels else None
    a = (TODAY - latest).days if latest else None
    st = 'ok' if len(labels) >= 3 and a is not None and a <= 9 else 'warn'
    add('H.4.1 이력', st, f"{len(labels)}주 · 최신 {labels[0] if labels else '?'}")


def ici_source_week():
    """ICI 원문 페이지의 최신 '주 마감일' — Worker 수집이 멈췄는지 가리기 위해 (실패하면 None)"""
    req = urllib.request.Request('https://www.ici.org/research/stats/mmf', headers={
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Safari/537.36',
        'Accept': 'text/html'})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            html = r.read().decode('utf-8', 'replace')
    except Exception as e:  # noqa: BLE001
        return None, f'원문 조회 실패 {type(e).__name__}: {e}'
    m = re.search(r'week ended\s+\w+,\s+(\w+ \d+(?:,?\s*\d{4})?)', html, re.I)
    if not m:
        return None, f'원문에서 주차 문구를 못 찾음 (HTML {len(html)}자) — 페이지 형식 변경 의심'
    txt = m.group(1).strip()
    if not re.search(r'\d{4}', txt):
        txt += f', {TODAY.year}'
    try:
        return dt.datetime.strptime(re.sub(r',?\s+', ' ', txt), '%B %d %Y').date(), None
    except ValueError:
        return None, f'원문 날짜 해석 실패: {txt!r}'


def c_ici():
    d = get('/ici')
    a = age_days(d.get('weekEnded'))
    src, err = ici_source_week()
    kv = dt.date.fromisoformat(str(d.get('weekEnded'))[:10]) if d.get('weekEnded') else None
    behind = src is not None and kv is not None and src > kv
    st = 'warn' if (a is None or a > 12 or behind) else 'ok'
    note = f"원문 최신 {src}" if src else (err or '')
    if behind:
        note += ' — 원문에 새 주차가 있는데 Worker가 못 받음(수집·파싱 확인)'
    add('ICI MMF', st, f"주차 {d.get('weekEnded')} · 이력 {d.get('kvCount')}주 · {note}")


# ── 레포 데이터 파일 ─────────────────────────────────────
def c_auctions():
    d = json.load(open('data/auction_results.json', encoding='utf-8'))
    rs = d.get('results') or []
    empty = sum(1 for r in rs if not r.get('auction_date'))
    if empty:
        add('경매 데이터 스키마', 'fail', f'경매일 빈 레코드 {empty}건 — TreasuryDirect 스키마 변경 의심')
    else:
        add('경매 데이터 스키마', 'ok', f"{len(rs)}건 · 갱신 {d.get('updated', '')[:16]}")
    late = [f"{r['auction_date']} {r['security_term']} {r['security_type']}" for r in rs
            if r.get('security_type') in ('Note', 'Bond', 'TIPS') and not r.get('summary')
            and 2 <= age_days(r['auction_date']) <= 14]
    add('경매 요약', 'warn' if late else 'ok', f"요약 지연(2~14일): {late or '없음'}")


def c_econ():
    try:
        cal = json.load(open('data/econ_calendar.json', encoding='utf-8'))
    except FileNotFoundError:
        add('이벤트 결과', 'warn', 'data/econ_calendar.json 없음 — fetch-econ-calendar.yml 실행 전')
        return
    try:
        res = json.load(open('data/econ_results.json', encoding='utf-8'))
    except FileNotFoundError:
        res = {}
    published, pending, rejects = res.get('results') or {}, res.get('pending') or {}, res.get('rejects') or {}
    # 발표 2~10일 지났는데 게시도 보류도 아닌 것 = 에이전트가 못 찾았거나 안 돈 것
    missing = [e['key'] for e in cal.get('events', [])
               if 2 <= age_days(e['date']) <= 10 and not e.get('estimated')
               and e['key'] not in published and e['key'] not in pending]
    stale_pending = [k for k in pending if age_days(k[:10]) > 3]
    bad = missing or stale_pending or rejects
    add('이벤트 결과', 'warn' if bad else 'ok',
        f"게시 {len(published)}건 · 누락 {missing or '없음'} · 3일 넘은 보류 {stale_pending or '없음'} · 거부 {list(rejects) or '없음'}")


def c_daily():
    import daily_common as dc
    st = dc.status(NOW, cutoff=dt.time(23, 15))
    label = {'facts': '팩트시트 없음(daily-facts 미실행 — cron-job.org daily-facts 확인)',
             'draft': '초안 없음(리포트 예약작업 미실행)', 'report': '게시 안 됨(검증 실패 이슈 확인)'}
    note = '' if TODAY.year < int(dc.HOLIDAY_HORIZON) else f' · NYSE 휴장일 목록이 {dc.HOLIDAY_HORIZON}년까지 — daily_common.py에 다음 해 추가'
    add('데일리 리포트', 'warn' if st['missing'] or note else 'ok',
        f"세션 {st['expected']}: {label.get(st['missing'], '게시됨')}{note}")


def c_actions():
    since = (NOW - dt.timedelta(hours=24)).strftime('%Y-%m-%dT%H:%M:%SZ')
    d = get(f'https://api.github.com/repos/{REPO}/actions/runs?status=failure&per_page=50&created=%3E{since}')
    fails, recovered, latest = [], [], {}
    for r in d.get('workflow_runs', []):
        wid = r['workflow_id']
        if wid not in latest:   # 워크플로별 가장 최근 완료 실행 — 실패 이후 성공했으면 이미 복구된 것
            runs = get(f'https://api.github.com/repos/{REPO}/actions/workflows/{wid}/runs?status=completed&per_page=1')
            latest[wid] = (runs.get('workflow_runs') or [{}])[0].get('conclusion')
        label = f"{r['name']} ({r['created_at'][11:16]}Z)"
        (recovered if latest[wid] == 'success' else fails).append(label)
    detail = fails or '없음'
    if recovered:
        detail = f"{detail} · 이후 성공으로 복구됨: {recovered}"
    add('GitHub Actions 실패(24h)', 'warn' if fails else 'ok', detail)


for name, fn in [('T1 순유동성', c_liq), ('T2 실물경제', c_t2), ('T3 글로벌', c_t3), ('시세 스냅샷', c_market), ('이벤트 캘린더', c_calendar),
                 ('FOMC 일정 하드코딩', c_fomc_horizon), ('유동성 예측모델', c_tower), ('뉴스 수집·번역', c_news),
                 ('뉴스 다이제스트', c_digest), ('H.4.1 이력', c_h41), ('ICI MMF', c_ici),
                 ('경매 데이터', c_auctions), ('이벤트 결과', c_econ), ('데일리 리포트', c_daily), ('GitHub Actions', c_actions)]:
    check(name, fn)

order = {'ok': 0, 'warn': 1, 'fail': 2}
overall = max((c['status'] for c in checks), key=lambda s: order[s], default='ok')
report = {'checked_at': NOW.isoformat(timespec='seconds'), 'status': overall, 'checks': checks}

for c in checks:
    print(f"{ {'ok': '✅', 'warn': '⚠️', 'fail': '❌'}[c['status']] } {c['name']}: {c['detail']}")
print(f'\n종합: {overall}')
if '--out' in sys.argv:
    with open(sys.argv[sys.argv.index('--out') + 1], 'w', encoding='utf-8') as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
