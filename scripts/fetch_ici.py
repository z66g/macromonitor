"""ICI 주간 MMF 잔고 → KV mmf_history_v1 (GitHub Actions).

출처: ICI가 매주 공개하는 공식 엑셀 https://www.ici.org/mm_summary_data_<연도>.xls
      (최근 20주, 주차별 총·기관·소매 순자산 TNA, 백만 달러 — 이전 주 수정치 포함)
접속: 봇임을 밝히는 User-Agent로 요청한다. 브라우저를 흉내 낸 요청은 ICI(Akamai)가 403으로 막는다 —
      Worker의 기존 스크래핑이 자주 실패하던 원인. robots.txt는 /research·파일 경로를 막지 않는다.
쓰기: 파일 범위의 주차는 엑셀 값으로 교체(수정치 반영·누락 주차 채움), 범위 밖 과거 이력은 보존, 최대 52주.
      검증(합계·범위·최신성)에 실패하면 쓰지 않는다(운영 원칙 2).
  python3 scripts/fetch_ici.py            # 수집 → KV 반영
  python3 scripts/fetch_ici.py --dry-run  # 파싱 결과만 출력
"""
import datetime as dt
import io
import json
import os
import re
import sys
import time

import requests
import xlrd

UA = 'MacroMonitorBot/1.0 (+https://macromonitor.zbbg.kr; weekly MMF stats)'
KEY = 'mmf_history_v1'
TTL = 86400 * 400
DRY = '--dry-run' in sys.argv
NOW = dt.datetime.now(dt.timezone.utc)
COL_TOTAL, COL_INST, COL_RETAIL = 2, 14, 26        # TNA 열 (헤더 행 4~8로 확인)


def get(url, tries=3):
    last = None
    for i in range(tries):
        try:
            r = requests.get(url, headers={'User-Agent': UA}, timeout=40)
            if r.status_code == 200:
                return r
            last = f'HTTP {r.status_code}'
            if r.status_code == 404:
                break
        except requests.RequestException as e:
            last = str(e)
        time.sleep(10 * (i + 1))
    raise RuntimeError(f'{url}: {last}')


def load_xls():
    """올해 파일, 연초에 아직 없으면 작년 파일"""
    errs = []
    for y in (NOW.year, NOW.year - 1):
        try:
            return xlrd.open_workbook(file_contents=get(f'https://www.ici.org/mm_summary_data_{y}.xls').content).sheet_by_index(0)
        except Exception as e:  # noqa: BLE001
            errs.append(str(e))
    raise SystemExit('ICI 엑셀 조회 실패: ' + ' / '.join(errs))


def parse(sh):
    hdr = ' '.join(str(c.value) for r in range(4, 9) for c in sh.row(r)).upper()
    if 'INSTITUTIONAL' not in hdr or 'RETAIL' not in hdr or 'TNA' not in hdr:
        raise SystemExit('ICI 엑셀 형식이 바뀜 (INSTITUTIONAL/RETAIL/TNA 헤더 없음) — 열 위치 재확인 필요')
    inst_at = [i for i, c in enumerate(sh.row(4)) if 'INSTITUTIONAL' in str(c.value).upper()]
    ret_at = [i for i, c in enumerate(sh.row(4)) if 'RETAIL' in str(c.value).upper()]
    if inst_at != [COL_INST - 1] or ret_at != [COL_RETAIL - 1]:
        raise SystemExit(f'ICI 엑셀 열 위치 변경: 기관 {inst_at}, 소매 {ret_at}')
    rows = []
    for r in range(9, sh.nrows):
        m = re.match(r'\s*(\d{2})/(\d{2})/(\d{4})', str(sh.cell_value(r, 0)))
        if not m:
            continue
        try:
            tot, inst, ret = (float(sh.cell_value(r, c)) for c in (COL_TOTAL, COL_INST, COL_RETAIL))
        except ValueError:
            continue
        rows.append({'weekEnded': f'{m.group(3)}-{m.group(1)}-{m.group(2)}', 'tot': tot, 'inst': inst, 'ret': ret})
    rows.sort(key=lambda x: x['weekEnded'])
    out = []
    for i, x in enumerate(rows):
        prev = rows[i - 1]['tot'] if i else None
        out.append({'weekEnded': x['weekEnded'], 'total': round(x['tot'] / 1e6, 3), 'totalB': round(x['tot'] / 1e3, 1),
                    'retail': round(x['ret'] / 1e6, 3), 'inst': round(x['inst'] / 1e6, 3),
                    'changeB': round((x['tot'] - prev) / 1e3, 2) if prev is not None else None,
                    'savedAt': NOW.date().isoformat(), 'source': 'ici_xls'})
    return out


def validate(rows):
    errs = []
    if len(rows) < 8:
        errs.append(f'주차 {len(rows)}개뿐')
    for x in rows:
        if not 3 <= x['total'] <= 15:
            errs.append(f"{x['weekEnded']} 총잔고 {x['total']}T 범위 밖")
        if abs(x['retail'] + x['inst'] - x['total']) > 0.02 * x['total']:
            errs.append(f"{x['weekEnded']} 소매+기관 ≠ 총잔고")
        if x['changeB'] is not None and abs(x['changeB']) > 400:
            errs.append(f"{x['weekEnded']} 주간 변화 {x['changeB']}B 이상")
    if rows:
        age = (NOW.date() - dt.date.fromisoformat(rows[-1]['weekEnded'])).days
        if age > 21:
            errs.append(f"최신 주차 {rows[-1]['weekEnded']}가 {age}일 전")
    return errs


def iso(v):
    """옛 이력의 'April 1, 2026' 같은 날짜도 ISO로"""
    s = str(v or '')
    if re.match(r'\d{4}-\d{2}-\d{2}$', s):
        return s
    for fmt in ('%B %d, %Y', '%B %d %Y'):
        try:
            return dt.datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            pass
    return None


def main():
    rows = parse(load_xls())
    errs = validate(rows)
    for x in rows[-4:]:
        print('  ', json.dumps(x, ensure_ascii=False))
    print(f'ICI 엑셀 {len(rows)}주: {rows[0]["weekEnded"]} ~ {rows[-1]["weekEnded"]}' if rows else 'ICI 엑셀 0주')
    if errs:
        raise SystemExit('검증 실패 — KV 미반영: ' + '; '.join(errs[:5]))
    if DRY:
        print('dry-run — KV 미반영')
        return
    url = (f"https://api.cloudflare.com/client/v4/accounts/{os.environ['CLOUDFLARE_ACCOUNT_ID']}"
           f"/storage/kv/namespaces/{os.environ['KV_NAMESPACE_ID']}/values/{KEY}")
    hdr = {'Authorization': f"Bearer {os.environ['CLOUDFLARE_API_TOKEN']}"}
    r = requests.get(url, headers=hdr, timeout=30)
    if r.status_code not in (200, 404):
        raise SystemExit(f'KV 읽기 실패 {r.status_code} — 기존 이력 보호 위해 중단')
    old = r.json() if r.status_code == 200 else []
    if not isinstance(old, list):
        raise SystemExit('KV 이력 형식 이상 — 중단')
    first = rows[0]['weekEnded']
    keep = {}
    for h in old:                                   # 엑셀 범위 이전 이력만 보존 (ISO 정규화·중복 제거)
        w = iso(h.get('weekEnded'))
        if w and w < first and w not in keep:
            keep[w] = {**h, 'weekEnded': w}
    new = sorted(list(keep.values()) + rows, key=lambda h: h['weekEnded'], reverse=True)[:52]
    strip = lambda hs: [{k: v for k, v in h.items() if k != 'savedAt'} for h in hs]
    if strip(new) == strip(old):
        print(f'변경 없음 — 최신 {rows[-1]["weekEnded"]} (이력 {len(new)}주)')
        return
    added = sorted({h['weekEnded'] for h in rows} - {iso(h.get('weekEnded')) for h in old})
    w = requests.put(url, headers=hdr, params={'expiration_ttl': TTL}, data=json.dumps(new, ensure_ascii=False).encode(), timeout=30)
    w.raise_for_status()
    print(f'KV 반영: 이력 {len(new)}주 · 최신 {rows[-1]["weekEnded"]} · 새로 채운 주차 {added or "없음"}')


if __name__ == '__main__':
    main()
