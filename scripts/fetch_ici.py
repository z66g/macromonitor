"""ICI 주간 MMF 잔고 → KV mmf_history_v1 (GitHub Actions 릴레이).

Worker의 ici.org 스크래핑이 자주 실패해 주차가 빠지고 늦게 들어오던 문제(2026-10~11: 10/21·10/28 누락, 11/25 미수신) 대응.
Worker와 같은 형식·같은 파싱 규칙으로 이력에 합친다(같은 주차는 수정치로 교체, 내림차순, 최대 52주).
빈 값·이상한 값은 쓰지 않는다(운영 원칙 2). Worker /ici는 이 KV만 읽는다.
  python3 scripts/fetch_ici.py            # 수집 → KV 반영
  python3 scripts/fetch_ici.py --dry-run  # 파싱 결과만 출력
"""
import datetime as dt
import json
import os
import re
import sys
import time

import requests

URL = 'https://www.ici.org/research/stats/mmf'
KEY = 'mmf_history_v1'
TTL = 86400 * 400
DRY = '--dry-run' in sys.argv
NOW = dt.datetime.now(dt.timezone.utc)


def fetch_html():
    hdr = {'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Safari/537.36',
           'Accept': 'text/html,application/xhtml+xml', 'Accept-Language': 'en-US,en;q=0.9'}
    last = None
    for i in range(3):
        try:
            r = requests.get(URL, headers=hdr, timeout=40)
            if r.status_code == 200 and 'trillion' in r.text:
                return r.text
            last = f'HTTP {r.status_code}, {len(r.text)}자'
        except requests.RequestException as e:
            last = str(e)
        time.sleep(10 * (i + 1))
    raise SystemExit(f'ICI 페이지 조회 실패: {last}')


def parse(html):
    text = re.sub(r'<[^>]+>', ' ', html)
    text = re.sub(r'\s+', ' ', text)
    m = re.search(r'\$([\d.]+)\s*trillion', text, re.I)
    total = float(m.group(1)) if m else None
    flows = [((-1 if f.group(0).lower().startswith('decreased') else 1) * float(f.group(1)), float(f.group(2)))
             for f in re.finditer(r'(?:increased|decreased) by \$([\d.]+)\s*billion to \$([\d.]+)\s*trillion', text, re.I)][:5]
    d = re.search(r'week ended\s+\w+,\s+(\w+ \d+(?:,?\s*\d{4})?)', text, re.I)
    if total is None or not d:
        raise SystemExit(f'ICI 파싱 실패 (total={total}, 주차={bool(d)}) — 페이지 형식 변경 의심')
    ds = d.group(1).strip()
    if not re.search(r'\d{4}', ds):
        ds += f', {NOW.year}'
    week = dt.datetime.strptime(re.sub(r',?\s+', ' ', ds), '%B %d %Y').date()
    if week > NOW.date() + dt.timedelta(days=1):           # 연말에 연도 없는 날짜가 미래로 해석되면 작년
        week = week.replace(year=week.year - 1)
    change = flows[0][0] if flows else None
    retail = flows[1][1] if len(flows) > 1 else None
    inst = round(total - retail, 3) if retail is not None else None
    return {'weekEnded': week.isoformat(), 'total': round(total, 3), 'totalB': round(total * 1000, 1),
            'retail': round(retail, 3) if retail is not None else None, 'inst': inst,
            'changeB': round(change, 2) if change is not None else None, 'savedAt': NOW.date().isoformat()}


def validate(e):
    errs = []
    if not 3 <= e['total'] <= 15:
        errs.append(f"총잔고 {e['total']}T 범위 밖")
    age = (NOW.date() - dt.date.fromisoformat(e['weekEnded'])).days
    if not -1 <= age <= 21:
        errs.append(f"주차 {e['weekEnded']}가 {age}일 전")
    if e['retail'] is not None and not 0 < e['retail'] < e['total']:
        errs.append(f"소매 {e['retail']} 이상")
    if e['changeB'] is not None and abs(e['changeB']) > 400:
        errs.append(f"주간 변화 {e['changeB']}B 이상")
    return errs


def kv():
    base = (f"https://api.cloudflare.com/client/v4/accounts/{os.environ['CLOUDFLARE_ACCOUNT_ID']}"
            f"/storage/kv/namespaces/{os.environ['KV_NAMESPACE_ID']}/values/{KEY}")
    return base, {'Authorization': f"Bearer {os.environ['CLOUDFLARE_API_TOKEN']}"}


def main():
    e = parse(fetch_html())
    print('ICI 원문:', json.dumps(e, ensure_ascii=False))
    errs = validate(e)
    if errs:
        raise SystemExit('검증 실패 — KV 미반영: ' + '; '.join(errs))
    if DRY:
        print('dry-run — KV 미반영')
        return
    url, hdr = kv()
    r = requests.get(url, headers=hdr, timeout=30)
    hist = r.json() if r.status_code == 200 else []
    if r.status_code not in (200, 404) or not isinstance(hist, list):
        raise SystemExit(f'KV 읽기 실패 {r.status_code} — 기존 이력 보호 위해 중단')
    strip = lambda h: {k: v for k, v in h.items() if k != 'savedAt'}
    old = next((h for h in hist if h.get('weekEnded') == e['weekEnded']), None)
    if old and strip(old) == strip(e):
        print(f"변경 없음 — 최신 {e['weekEnded']} 이미 있음 (이력 {len(hist)}주)")
        return
    hist = [h for h in hist if h.get('weekEnded') != e['weekEnded']] + [e]
    hist = sorted(hist, key=lambda h: str(h.get('weekEnded')), reverse=True)[:52]
    w = requests.put(url, headers=hdr, params={'expiration_ttl': TTL}, data=json.dumps(hist, ensure_ascii=False).encode(), timeout=30)
    w.raise_for_status()
    print(f"KV 반영: {e['weekEnded']} {'수정' if old else '추가'} (이력 {len(hist)}주)")


if __name__ == '__main__':
    main()
