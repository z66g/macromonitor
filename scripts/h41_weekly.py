"""주간 유동성(H.4.1) 텔레그램 — 한 장짜리 인포그래픽.

흐름: Worker 데이터 수집 → 카드 값 계산(결정적) → HTML → PNG(scripts/render_png.mjs) → sendPhoto(짧은 캡션)
      그림 생성이 실패하면 같은 값으로 짧은 텍스트를 보낸다(발송 자체는 빠지지 않게).

사용:
  python3 scripts/h41_weekly.py                       # 수집 → 그림 → 발송
  python3 scripts/h41_weekly.py --no-send --out x.png # 발송 없이 그림만 (미리보기)
  python3 scripts/h41_weekly.py --data data.json ...  # 수집 대신 저장된 원자료로 (로컬 렌더 시험)
  --dump 은 수집한 원자료를 로그에 DATA_JSON 한 줄로 출력
"""
import argparse
import datetime as dt
import html
import json
import os
import subprocess
import sys
from pathlib import Path

import requests

WORKER = os.environ.get('WORKER_URL', 'https://macrolens-worker.macrolens.workers.dev')
SITE = 'https://macromonitor.zbbg.kr'
ROOT = Path(__file__).resolve().parent.parent


# ─────────────────────────── 수집 ───────────────────────────
def fetch(path, timeout=40):
    try:
        r = requests.get(WORKER + path, headers={'User-Agent': 'MacroMonitor-Actions/1.0'}, timeout=timeout)
        r.raise_for_status()
        return r.json()
    except Exception as e:  # noqa: BLE001 — 일부 실패는 '—'로 표시
        print(f'  {path} 실패: {e}')
        return None


def collect():
    return {
        'h41': fetch('/h41-history?weeks=9'),      # 순유동성 9주 추이 + 전주 비교
        'liq': fetch('/liq', 45),
        'tower': fetch('/liq-tower', 45),
        'ici': fetch('/ici', 20),
    }


# ─────────────────────────── 계산 ───────────────────────────
def nl_of(r):
    v = [r.get(k) for k in ('reserve_credit', 'tga', 'on_rrp_domestic')]
    return v[0] - v[1] - v[2] if all(x is not None for x in v) else None


def build_card(raw):
    h41 = raw.get('h41') or {}
    rows = [r for r in (h41.get('raw') or []) if r and r.get('reserve_balances') is not None]
    if not rows:
        raise SystemExit('H.4.1 데이터 없음 — 발송 중단')
    cur, prev = rows[0], (rows[1] if len(rows) > 1 else {})

    def d(key):   # 전주 대비, 백만달러 → 십억달러
        a, b = cur.get(key), prev.get(key)
        return (a - b) / 1e3 if a is not None and b is not None else None

    nl, nl_p = nl_of(cur), nl_of(prev) if prev else None
    nl_d = (nl - nl_p) / 1e3 if nl is not None and nl_p is not None else None
    rc_d, tga_d, rrp_d = d('reserve_credit'), d('tga'), d('on_rrp_domestic')
    # 순유동성 변화 = 연준 자산 Δ − TGA Δ − RRP Δ  (TGA·RRP가 늘면 시중 유동성은 줄어듦)
    contrib = [
        ('연준 자산', 'Reserve Bank Credit', rc_d, rc_d),
        ('재무부 계좌(TGA)', '늘면 시중 돈이 재무부로', tga_d, -tga_d if tga_d is not None else None),
        ('역레포(ON RRP)', '늘면 돈이 연준에 묶임', rrp_d, -rrp_d if rrp_d is not None else None),
    ]
    spark = [(r.get('date'), nl_of(r) / 1e6) for r in reversed(rows[:9]) if nl_of(r) is not None]   # 조달러, 오래된→최신

    liq, tower, ici = raw.get('liq') or {}, raw.get('tower') or {}, raw.get('ici') or {}
    nlm = liq.get('nlMomentum') or {}
    rr = liq.get('repoRegime') or {}
    bd = liq.get('bankDeposits') or {}
    dts = ((tower.get('fed') or {}).get('tgaDts') or {}).get('latest') or {}
    weeks = (tower.get('vampire') or {}).get('weeks') or []

    # 자금 이동 국면 (기존 텍스트 메시지와 같은 규칙)
    flow = None
    hist = ici.get('history') or []
    if (ici.get('kvCount') or 0) >= 5 and len(hist) >= 5 and rr.get('rrpDelta5d') is not None:
        m4 = (hist[0].get('totalB') or 0) - (hist[4].get('totalB') or 0) if hist[0].get('totalB') is not None and hist[4].get('totalB') is not None else None
        ser = bd.get('series') or []
        b4 = ser[0]['value'] - ser[4]['value'] if len(ser) >= 5 and ser[0].get('value') is not None and ser[4].get('value') is not None else None
        if m4 is not None and b4 is not None:
            if m4 > 0 and b4 < 0:
                ratio = m4 / abs(b4)
                flow = ('r', '예금 이탈 심화', f'4주 MMF↑ 예금↓ ({ratio:.1f}배)') if ratio > 1.5 else ('a', '조용한 예금 이동', f'4주 MMF↑ 예금↓ ({ratio:.1f}배)')
            elif m4 > 0:
                flow = ('g', '건강한 자금 대기', '4주 예금↑ MMF↑')
            elif rr['rrpDelta5d'] < 0:
                flow = ('g', '실질 유동성 팽창', '4주 MMF↓ · RRP↓')
            else:
                flow = ('a', '자금 재분배', '4주 MMF↓ · RRP↑')
    REPO = {'expansion': ('g', '정상 유입', 'RRP↓ · SOFR 거래량↑'), 'divergence': ('a', '분산·대기', 'RRP↓ · SOFR 거래량↓'),
            'contraction': ('r', '유동성 파킹', 'RRP↑ · 연준으로 재유입')}
    repo = REPO.get(rr.get('regime'))
    score = nlm.get('score')
    mom = None
    if score is not None:
        mom = ('g' if score > 3 else 'r' if score < -3 else 'n', f'{score:+.1f}',
               {'risk_on': '확장 국면', 'risk_off': '수축 국면'}.get(nlm.get('regime'), '중립'))

    if nl_d is None:
        verdict = ('n', '전주 비교 불가')
    elif nl_d > 50:
        verdict = ('g', '유동성 순증')
    elif nl_d < -50:
        verdict = ('r', '유동성 순감')
    else:
        verdict = ('n', '소폭 변화 · 중립')

    def rng(r):   # '2026-11-30 ~ 2026-12-06' → '11/30~12/6'
        a, _, b = str(r).partition(' ~ ')
        return f'{fmt_md(a)}~{fmt_md(b)}' if b else fmt_md(a)
    danger = [rng(w.get('dateRange', '')) for w in weeks if w.get('isDangerZone')]
    return {
        'date': cur.get('date'), 'release': cur.get('releaseDate'),
        'nl': nl / 1e6 if nl is not None else None, 'nl_d': nl_d, 'verdict': verdict,
        'contrib': contrib, 'spark': spark,
        'tiles': [
            ('준비금', cur.get('reserve_balances'), d('reserve_balances'), 'T', False, None),
            ('TGA', cur.get('tga'), tga_d, 'B', True,
             f"DTS {fmt_md(dts.get('date'))} ${dts['close']:,.0f}B" if dts.get('close') is not None else None),
            ('ON RRP', cur.get('on_rrp_domestic'), rrp_d, 'B', True, None),
            ('MMF 잔고', ici.get('total') * 1e6 if ici.get('total') is not None else None, ici.get('changeB'), 'T', None, 'ICI 주간'),
        ],
        'weeks': [{'label': w.get('label', '').replace('Week ', 'W'), 'range': w.get('dateRange', ''), 'v': w.get('netDrain'),
                   'danger': bool(w.get('isDangerZone'))} for w in weeks[:4]],
        'danger': danger,
        'regimes': [('NL 모멘텀', mom), ('자금 이동', flow), ('민간 레포', repo)],
    }


# ─────────────────────────── 서식 ───────────────────────────
def fmt_md(s):
    s = str(s or '')
    if len(s) == 8 and s.isdigit():   # H.4.1 date 필드는 YYYYMMDD
        s = f'{s[:4]}-{s[4:6]}-{s[6:]}'
    try:
        x = dt.date.fromisoformat(s[:10])
        return f'{x.month}/{x.day}'
    except ValueError:
        return str(s or '—')


def money(v_m, unit):   # v_m: 백만달러
    if v_m is None:
        return '—'
    if unit == 'T':
        return f'${v_m / 1e6:.2f}T'
    b = v_m / 1e3
    return f'${b:,.1f}B' if abs(b) < 10 else f'${b:,.0f}B'


def delta_b(v, nd=1):
    if v is None:
        return '—'
    if abs(v) >= 1000:
        return f'{"+" if v >= 0 else "−"}${abs(v) / 1e3:.2f}T'
    return f'{"+" if v >= 0 else "−"}${abs(v):,.{nd}f}B'


COL = {'g': '#3FB950', 'a': '#F0B429', 'r': '#F85149', 'n': '#8B949E'}
BG = {'g': '#0D3321', 'a': '#2D1F00', 'r': '#3D0000', 'n': '#21262D'}
E = html.escape


def spark_svg(pts, w=460, h=64):
    if len(pts) < 2:
        return ''
    vs = [v for _, v in pts]
    lo, hi = min(vs), max(vs)
    pad = (hi - lo) * 0.15 or 0.05
    lo, hi = lo - pad, hi + pad
    xs = [8 + i * (w - 16) / (len(pts) - 1) for i in range(len(pts))]
    ys = [h - 14 - (v - lo) / (hi - lo) * (h - 24) for v in vs]
    line = ' '.join(f'{x:.1f},{y:.1f}' for x, y in zip(xs, ys))
    area = f'8,{h - 14} ' + line + f' {xs[-1]:.1f},{h - 14}'
    up = vs[-1] >= vs[-2]
    c = '#3FB950' if up else '#F85149'
    labels = (f'<text x="8" y="{h - 1}" class="sx">{E(fmt_md(pts[0][0]))}</text>'
              f'<text x="{w - 8}" y="{h - 1}" class="sx" text-anchor="end">{E(fmt_md(pts[-1][0]))}</text>')
    return (f'<svg viewBox="0 0 {w} {h}" width="100%" aria-hidden="true">'
            f'<defs><linearGradient id="sg" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#58A6FF" stop-opacity=".35"/>'
            f'<stop offset="1" stop-color="#58A6FF" stop-opacity="0"/></linearGradient></defs>'
            f'<polygon points="{area}" fill="url(#sg)"/><polyline points="{line}" fill="none" stroke="#58A6FF" stroke-width="2" stroke-linejoin="round"/>'
            f'<circle cx="{xs[-1]:.1f}" cy="{ys[-1]:.1f}" r="4" fill="{c}" stroke="#0D1117" stroke-width="2"/>{labels}</svg>')


def contrib_rows(card):
    items = card['contrib'] + [('순유동성', '= 연준 자산 − TGA − RRP', None, card['nl_d'])]
    scale = max([abs(c) for *_, c in items if c is not None] + [1])
    out = []
    for i, (name, sub, raw_d, c) in enumerate(items):
        total = i == 3
        if c is None:
            bar, val = '', '—'
        else:
            wpct = max(1.5, abs(c) / scale * 50)
            col = '#3FB950' if c >= 0 else '#F85149'
            side = f'left:50%;width:{wpct:.1f}%' if c >= 0 else f'right:50%;width:{wpct:.1f}%'
            bar = f'<i class="bar" style="{side};background:{col};{"opacity:.85" if not total else ""}"></i>'
            val = f'<b style="color:{col}">{delta_b(c)}</b>'
        note = '' if total or raw_d is None or i == 0 else f'<span class="raw">{E(name.split("(")[-1].rstrip(")"))} {delta_b(raw_d)}</span>'
        out.append(f'<div class="crow{" total" if total else ""}"><div class="cname"><b>{E(name)}</b><span>{E(sub)}</span></div>'
                   f'<div class="ctrack"><i class="axis"></i>{bar}</div><div class="cval">{val}{note}</div></div>')
    return ''.join(out)


def drain_bars(weeks):
    if not weeks:
        return '<div class="muted">전망 데이터 없음</div>'
    vmax = max([abs(w['v']) for w in weeks if w['v'] is not None] + [60])
    cells = []
    for w in weeks:
        v = w['v']
        hpct = 0 if v is None else min(100, abs(v) / vmax * 100)
        col = '#F85149' if w['danger'] else ('#F0B429' if (v or 0) > 30 else '#3FB950' if (v or 0) <= 0 else '#58A6FF')
        cells.append(f'<div class="dw"><div class="dv" style="color:{col}">{"—" if v is None else f"{v:+.0f}B"}</div>'
                     f'<div class="dbox"><i style="height:{hpct:.0f}%;background:{col}"></i></div>'
                     f'<div class="dl">{E(w["label"])}</div><div class="dr">{E(fmt_md(w["range"].split(" ~ ")[0]))}~</div></div>')
    return ('<div class="drain">' + ''.join(cells) + '</div>'
            '<div class="dleg">＋ = 시중 유동성 흡수(국채 발행·QT 등) · － = 공급 · 50B 넘으면 빨강</div>')


def render_html(card):
    v_col, v_txt = card['verdict']
    tiles = []
    for name, val, dlt, unit, invert, note in card['tiles']:
        if dlt is None:
            dcol, dtxt = '#8B949E', '—'
        else:
            good = (dlt < 0) if invert else (dlt > 0) if invert is not None else None
            dcol = '#8B949E' if good is None else ('#3FB950' if good else '#F85149')
            dtxt = delta_b(dlt) + ' 주간'
        tiles.append(f'<div class="tile"><div class="tn">{E(name)}</div><div class="tv">{money(val, unit)}</div>'
                     f'<div class="td" style="color:{dcol}">{E(dtxt)}</div>{f"<div class=tnote>{E(note)}</div>" if note else ""}</div>')
    regs = []
    for name, rg in card['regimes']:
        if not rg:
            regs.append(f'<div class="reg"><div class="rn">{E(name)}</div><div class="rv" style="color:#8B949E">데이터 대기</div></div>')
        else:
            k, title, sub = rg
            regs.append(f'<div class="reg" style="border-color:{COL[k]}55"><div class="rn">{E(name)}</div>'
                        f'<div class="rv" style="color:{COL[k]}">{E(title)}</div><div class="rs">{E(sub)}</div></div>')
    foot = f'드레인 집중 주간: {", ".join(E(x) for x in card["danger"])} — 국채 경매 소화 주시' if card['danger'] else '4주 내 드레인 위험 구간 없음'
    nl_txt = f'${card["nl"]:.2f}T' if card['nl'] is not None else '—'
    nl_d = card['nl_d']
    nl_dcol = '#8B949E' if nl_d is None else ('#3FB950' if nl_d >= 0 else '#F85149')
    return f"""<!doctype html><html lang="ko"><head><meta charset="utf-8"><style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{background:#0D1117;font-family:"Noto Sans CJK KR","Noto Sans KR","Apple SD Gothic Neo",sans-serif;color:#E6EDF3;}}
#card{{width:540px;padding:26px 24px 20px;background:radial-gradient(120% 60% at 100% 0%,#13233B 0%,#0D1117 55%);}}
.top{{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}}
.brand{{font-size:12px;font-weight:800;letter-spacing:.14em;color:#8B949E}}.brand b{{color:#F0B429}}
h1{{font-size:24px;font-weight:800;margin-top:4px;letter-spacing:-.01em}}
.asof{{text-align:right;font-size:11px;color:#8B949E;line-height:1.5;white-space:nowrap}}.asof b{{color:#C9D1D9;font-weight:600}}
.hero{{margin-top:16px;padding:16px 18px 10px;border:1px solid #21262D;border-radius:14px;background:#0B0F14}}
.hl{{display:flex;align-items:baseline;gap:10px;flex-wrap:wrap}}
.hk{{font-size:12px;color:#8B949E}}.hv{{font-size:40px;font-weight:800;letter-spacing:-.02em;font-variant-numeric:tabular-nums}}
.hd{{font-size:18px;font-weight:700;font-variant-numeric:tabular-nums}}
.pill{{margin-left:auto;font-size:12px;font-weight:700;padding:4px 11px;border-radius:999px;border:1px solid}}
.sx{{font-size:10px;fill:#6E7681}}
h2{{font-size:11px;font-weight:700;color:#8B949E;letter-spacing:.06em;margin:18px 0 8px;display:flex;align-items:center;gap:8px}}
h2::after{{content:"";flex:1;height:1px;background:#21262D}}
.crow{{display:grid;grid-template-columns:138px 1fr 108px;align-items:center;gap:10px;padding:6px 0}}
.crow.total{{border-top:1px dashed #30363D;margin-top:2px;padding-top:9px}}
.cname b{{display:block;font-size:13px}}.cname span{{display:block;font-size:10px;color:#6E7681;margin-top:1px}}
.ctrack{{position:relative;height:14px}}.axis{{position:absolute;left:50%;top:-4px;bottom:-4px;width:1px;background:#30363D}}
.bar{{position:absolute;top:0;height:14px;border-radius:3px}}
.cval{{text-align:right;font-variant-numeric:tabular-nums}}.cval b{{font-size:15px}}.raw{{display:block;font-size:10px;color:#6E7681}}
.total .cname b{{font-size:14px}}.total .cval b{{font-size:17px}}
.tiles{{display:grid;grid-template-columns:repeat(4,1fr);gap:8px}}
.tile{{background:#161B22;border:1px solid #21262D;border-radius:10px;padding:10px 10px 9px}}
.tn{{font-size:11px;color:#8B949E}}.tv{{font-size:17px;font-weight:800;margin-top:3px;font-variant-numeric:tabular-nums}}
.td{{font-size:11px;font-weight:600;margin-top:2px;font-variant-numeric:tabular-nums}}.tnote{{font-size:9.5px;color:#6E7681;margin-top:3px}}
.drain{{display:grid;grid-template-columns:repeat(4,1fr);gap:10px}}
.dw{{text-align:center}}.dv{{font-size:14px;font-weight:700;font-variant-numeric:tabular-nums}}
.dbox{{height:54px;margin:5px 18px 4px;background:#0B0F14;border:1px solid #21262D;border-radius:5px;display:flex;align-items:flex-end;overflow:hidden}}
.dbox i{{display:block;width:100%;border-radius:3px 3px 0 0}}
.dl{{font-size:11px;font-weight:700;color:#C9D1D9}}.dr{{font-size:10px;color:#6E7681}}
.regs{{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}}
.reg{{border:1px solid #30363D;border-radius:10px;padding:9px 10px;background:#161B22}}
.rn{{font-size:10.5px;color:#8B949E}}.rv{{font-size:14px;font-weight:800;margin-top:3px}}.rs{{font-size:10px;color:#8B949E;margin-top:2px}}
.muted{{font-size:11px;color:#6E7681}}.dleg{{font-size:10px;color:#6E7681;text-align:center;margin-top:6px}}
.foot{{margin-top:16px;padding-top:12px;border-top:1px solid #21262D;display:flex;justify-content:space-between;gap:10px;font-size:10.5px;color:#8B949E}}
.foot b{{color:#C9D1D9;font-weight:600}}
</style></head><body><div id="card">
<div class="top"><div><div class="brand"><b>M</b>ACRO<b>M</b>ONITOR</div><h1>주간 유동성</h1></div>
<div class="asof">Fed H.4.1 발표 <b>{E(fmt_md(card['date']))}</b><br>전주 대비 변화</div></div>
<div class="hero"><div class="hl"><span class="hk">순유동성</span><span class="hv">{nl_txt}</span>
<span class="hd" style="color:{nl_dcol}">{delta_b(nl_d)}</span>
<span class="pill" style="color:{COL[v_col]};background:{BG[v_col]};border-color:{COL[v_col]}88">{E(v_txt)}</span></div>
{spark_svg(card['spark'])}</div>
<h2>이번 주 무엇이 움직였나</h2>{contrib_rows(card)}
<h2>잔고</h2><div class="tiles">{''.join(tiles)}</div>
<h2>향후 4주 유동성 흡수(드레인) 전망</h2>{drain_bars(card['weeks'])}
<h2>국면</h2><div class="regs">{''.join(regs)}</div>
<div class="foot"><span>{foot}</span><b>macromonitor.zbbg.kr</b></div>
</div></body></html>"""


def caption(card):
    v_txt = card['verdict'][1]
    nl = f'${card["nl"]:.2f}T' if card['nl'] is not None else '—'
    return (f'📊 <b>주간 유동성</b> · H.4.1 {E(fmt_md(card["date"]))}\n'
            f'순유동성 {nl} ({E(delta_b(card["nl_d"]))}) — {E(v_txt)}\n'
            f'<a href="{SITE}">macromonitor.zbbg.kr</a>')


def fallback_text(card):
    lines = [caption(card), '']
    for name, _, _, c in card['contrib']:
        lines.append(f'• {E(name)} 기여 {E(delta_b(c))}')
    return '\n'.join(lines)


# ─────────────────────────── 발송 ───────────────────────────
def tg(method, **kw):
    tok, chat = os.environ.get('TELEGRAM_BOT_TOKEN'), os.environ.get('TELEGRAM_CHAT_ID')
    if not tok or not chat:
        raise SystemExit('텔레그램 secrets 없음')
    r = requests.post(f'https://api.telegram.org/bot{tok}/{method}', data={'chat_id': chat, 'parse_mode': 'HTML', **kw.get('data', {})},
                      files=kw.get('files'), timeout=60)
    j = r.json()
    if not j.get('ok'):
        raise RuntimeError(f'Telegram {method}: {j}')
    return j


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--data')
    ap.add_argument('--out', default='h41_weekly.png')
    ap.add_argument('--no-send', action='store_true')
    ap.add_argument('--dump', action='store_true')
    a = ap.parse_args()

    raw = json.loads(Path(a.data).read_text(encoding='utf-8')) if a.data else collect()
    if a.dump:
        print('DATA_JSON ' + json.dumps(raw, ensure_ascii=False, separators=(',', ':')), flush=True)
    card = build_card(raw)
    html_path = Path(a.out).with_suffix('.html')
    html_path.write_text(render_html(card), encoding='utf-8')
    png_ok = subprocess.run(['node', str(ROOT / 'scripts' / 'render_png.mjs'), str(html_path), a.out]).returncode == 0
    print(caption(card))
    if a.no_send:
        print('발송 생략 (--no-send)', 'PNG ok' if png_ok else 'PNG 실패')
        return 0 if png_ok else 1
    if png_ok:
        with open(a.out, 'rb') as f:
            tg('sendPhoto', data={'caption': caption(card)}, files={'photo': ('h41_weekly.png', f, 'image/png')})
        print('✅ 인포그래픽 발송')
    else:
        tg('sendMessage', data={'text': fallback_text(card), 'disable_web_page_preview': 'true'})
        print('⚠️ 그림 실패 — 텍스트로 발송')
    return 0


if __name__ == '__main__':
    sys.exit(main())
