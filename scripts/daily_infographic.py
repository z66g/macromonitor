"""데일리 시황 리포트(report.json) → 한 장짜리 인포그래픽 HTML/PNG.

텔레그램 발송(send_daily_telegram.py)이 이걸 불러 사진으로 보낸다. 실패하면 기존 텍스트 요약으로 대신 보낸다.
그림에 들어가는 값은 전부 report.json(검증 통과본)에서 — 새로 계산·생성하는 문장 없음.
  python3 scripts/daily_infographic.py data/daily/2026-11-27/report.json out.png
"""
import datetime as dt
import html
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
E = html.escape
DOW = '월화수목금토일'
REGIME = {'risk_on': ('g', 'Risk-On'), 'risk_off': ('r', 'Risk-Off'), 'transition': ('a', '전환 국면')}
COL = {'g': '#3FB950', 'a': '#F0B429', 'r': '#F85149', 'n': '#8B949E', 'b': '#58A6FF'}
BG = {'g': '#0D3321', 'a': '#2D1F00', 'r': '#3D0000', 'n': '#21262D'}
# 시장 9칸: (키, 짧은 이름, 색 규칙) — price: 오르면 초록 / inv: 오르면 빨강(VIX) / neu: 방향만(금리·달러)
MARKET = [('SPY', 'S&P 500', 'price'), ('QQQ', '나스닥100', 'price'), ('IWM', '러셀2000', 'price'),
          ('VIX', 'VIX', 'inv'), ('US10Y', '미 10년', 'neu'), ('DXY', '달러인덱스', 'neu'),
          ('GOLD', '금', 'price'), ('WTI', 'WTI', 'price'), ('BTC', '비트코인', 'price')]
PRETTY = {'risk_on': 'Risk-On', 'risk_off': 'Risk-Off'}


def tx(t):
    t = str(t or '')
    for k, v in PRETTY.items():
        t = re.sub(rf'\b{k}\b', v, t)
    return E(t)


def fmt_close(key, v):
    if v is None:
        return '—'
    if key.startswith('US'):
        return f'{v:.2f}%'
    if key in ('BTC',):
        return f'{v:,.0f}'
    if key in ('GOLD',):
        return f'{v:,.0f}'
    return f'{v:,.2f}'


def market_cells(rows):
    by = {r['key']: r for r in rows}
    out = []
    for key, name, rule in MARKET:
        r = by.get(key)
        if not r or r.get('chg_1d') is None:
            out.append(f'<div class="mk"><div class="mn">{E(name)}</div><div class="mv">—</div><div class="mc" style="color:#8B949E">—</div></div>')
            continue
        c, unit = r['chg_1d'], r.get('unit', '%')
        if rule == 'price':
            col = COL['g'] if c > 0 else COL['r'] if c < 0 else COL['n']
        elif rule == 'inv':
            col = COL['r'] if c > 0 else COL['g'] if c < 0 else COL['n']
        else:
            col = '#C9D1D9'
        arrow = '▲' if c > 0 else '▼' if c < 0 else '·'
        ch = f'{c:+.1f}bp' if unit == 'bp' else f'{c:+.2f}%'
        hot = abs(r.get('z_1d') or 0) >= 2
        out.append(f'<div class="mk{" hot" if hot else ""}"><div class="mn">{E(name)}</div><div class="mv">{fmt_close(key, r.get("close"))}</div>'
                   f'<div class="mc" style="color:{col}">{arrow} {E(ch)}</div></div>')
    return ''.join(out)


def anomaly_rows(anoms):
    out = []
    for a in anoms[:4]:
        s = float(a.get('score') or 0)
        w = min(100, s / 4 * 100)
        col = COL['r'] if s >= 3 else COL['a'] if s >= 2 else COL['b']
        txt = re.sub(r'\s*\((60일 변동성 대비|5일 변동 분포 대비)\s*', ' (', a.get('text', ''))
        out.append(f'<div class="an"><div class="at">{E(txt)}</div><div class="ab"><i style="width:{w:.0f}%;background:{col}"></i></div>'
                   f'<div class="as" style="color:{col}">{s:.1f}σ</div></div>')
    return ''.join(out)


def sector_bars(top, bot):
    items = [(x['name'], x['chg_1d']) for x in (top or [])] + [(x['name'], x['chg_1d']) for x in (bot or [])]
    if not items:
        return '<div class="muted">섹터 데이터 없음</div>'
    m = max(abs(v) for _, v in items) or 1
    rows = []
    for i, (n, v) in enumerate(items):
        if i == len(top or []):
            rows.append('<div class="sep">…</div>')
        col = COL['g'] if v > 0 else COL['r']
        rows.append(f'<div class="sr"><span class="sn">{E(n)}</span><span class="sb"><i style="width:{abs(v) / m * 100:.0f}%;background:{col}"></i></span>'
                    f'<span class="sv" style="color:{col}">{v:+.2f}%</span></div>')
    return ''.join(rows)


def plumbing_rows(p):
    nl, avg = p.get('net_liquidity_b'), p.get('nl_4w_avg_b')
    rows = []
    if nl is not None:
        diff = (nl - avg) if avg is not None else None
        col = COL['n'] if diff is None else (COL['g'] if diff >= 0 else COL['r'])
        rows.append(('순유동성', f'${nl:,.0f}B', f'4주 평균 {"위" if (diff or 0) >= 0 else "아래"} {abs(diff):,.0f}B' if diff is not None else '', col))
    sp = p.get('sofr_minus_iorb_bp')
    if sp is not None:
        rows.append(('SOFR − IORB', f'{sp:+.1f}bp', '0 위면 단기자금 압박', COL['r'] if sp > 0 else COL['g']))
    if p.get('tga_b') is not None:
        rows.append(('TGA', f'${p["tga_b"]:,.0f}B', '재무부 현금', '#C9D1D9'))
    if p.get('on_rrp_b') is not None:
        rows.append(('ON RRP', f'${p["on_rrp_b"]:,.1f}B', '역레포 잔고', '#C9D1D9'))
    return ''.join(f'<div class="pr"><span class="pn">{E(n)}</span><span class="pv" style="color:{c}">{E(v)}</span><span class="ps">{E(s)}</span></div>'
                   for n, v, s, c in rows) or '<div class="muted">배관 데이터 없음</div>'


def analog_block(stats):
    if not stats:
        return ''
    s = stats[0]
    f = (s.get('forward') or {}).get(s.get('asset')) or {}
    d20 = f.get('20d') or {}
    if not d20:
        return ''
    lo, hi = d20.get('worst', d20.get('p10')), d20.get('best')
    med, p10, up = d20.get('median'), d20.get('p10'), d20.get('pct_positive')
    if None in (lo, hi, med, p10, up):
        return ''
    span = (hi - lo) or 1
    pos = lambda v: (v - lo) / span * 100
    zero = f'<i class="zero" style="left:{pos(0):.1f}%"></i>' if lo < 0 < hi else ''
    return f'''<h2>과거 비슷했던 날 · 20일 뒤</h2>
<div class="anlg"><div class="ah"><b>{E(s.get("trigger", ""))}</b><span>{E(s.get("regime_filter") or "")} · 사례 {s.get("n")}번{" (표본 적음)" if (s.get("n") or 0) < 20 else ""}</span></div>
<div class="nums"><div><span>상승 비율</span><b>{up:.0f}%</b></div><div><span>중앙값</span><b style="color:{COL["g"] if med >= 0 else COL["r"]}">{med:+.2f}%</b></div>
<div><span>나쁜 10%</span><b style="color:{COL["r"]}">{p10:+.2f}%</b></div></div>
<div class="range"><i class="rl"></i>{zero}<i class="p10" style="left:{pos(p10):.1f}%"></i><i class="med" style="left:{pos(med):.1f}%"></i></div>
<div class="rlab"><span>최악 {lo:+.1f}%</span><span>최고 {hi:+.1f}%</span></div></div>'''


def render_html(r):
    d = dt.date.fromisoformat(r['session'])
    rk, rlabel = REGIME.get((r.get('regime') or {}).get('label'), ('n', '—'))
    db = r.get('dashboard') or {}
    drivers = ''.join(f'<div class="dv"><span class="dn">{i}</span><span>{tx(x.get("title"))}</span></div>'
                      for i, x in enumerate(r.get('drivers') or [], 1))
    watch = ''.join(f'<div class="wp">{tx(w.get("condition"))}</div>' for w in (r.get('watchpoints') or [])[:3])
    return f"""<!doctype html><html lang="ko"><head><meta charset="utf-8"><style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{background:#0D1117;font-family:"Noto Sans CJK KR","Noto Sans KR","Apple SD Gothic Neo",sans-serif;color:#E6EDF3}}
#card{{width:540px;padding:26px 24px 20px;background:radial-gradient(120% 50% at 0% 0%,#1B2333 0%,#0D1117 55%)}}
.top{{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}}
.brand{{font-size:12px;font-weight:800;letter-spacing:.14em;color:#8B949E}}.brand b{{color:#F0B429}}
.kicker{{font-size:13px;color:#C9D1D9;margin-top:4px;font-weight:600}}
.pill{{font-size:12px;font-weight:800;padding:5px 12px;border-radius:999px;border:1px solid;white-space:nowrap}}
h1{{font-size:24px;line-height:1.35;font-weight:800;margin-top:14px;letter-spacing:-.01em;word-break:keep-all}}
.one{{font-size:12.5px;line-height:1.6;color:#C9D1D9;margin-top:8px;word-break:keep-all}}
h2{{font-size:11px;font-weight:700;color:#8B949E;letter-spacing:.06em;margin:18px 0 8px;display:flex;align-items:center;gap:8px}}
h2::after{{content:"";flex:1;height:1px;background:#21262D}}
.mkt{{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}}
.mk{{background:#161B22;border:1px solid #21262D;border-radius:9px;padding:8px 10px}}
.mk.hot{{border-color:#F0B42988}}
.mn{{font-size:10.5px;color:#8B949E}}.mv{{font-size:15px;font-weight:700;margin-top:1px;font-variant-numeric:tabular-nums}}
.mc{{font-size:11.5px;font-weight:700;font-variant-numeric:tabular-nums}}
.dv{{display:flex;gap:10px;align-items:flex-start;padding:8px 0;border-bottom:1px solid #161B22;font-size:14.5px;font-weight:700;line-height:1.45;word-break:keep-all}}
.dn{{flex:0 0 22px;height:22px;border-radius:50%;background:#58A6FF22;color:#79B8FF;font-size:12px;display:flex;align-items:center;justify-content:center;margin-top:1px}}
.an{{display:grid;grid-template-columns:1fr 92px 38px;gap:8px;align-items:center;padding:4px 0}}
.at{{font-size:12px;color:#C9D1D9;line-height:1.4}}.ab{{height:7px;background:#161B22;border-radius:4px;overflow:hidden}}.ab i{{display:block;height:100%;border-radius:4px}}
.as{{font-size:11.5px;font-weight:700;text-align:right;font-variant-numeric:tabular-nums}}
.two{{display:grid;grid-template-columns:1fr 1fr;gap:14px}}
.sr{{display:grid;grid-template-columns:62px 1fr 52px;gap:6px;align-items:center;padding:2.5px 0;font-size:11.5px}}
.sn{{color:#C9D1D9}}.sb{{height:7px;background:#161B22;border-radius:4px;overflow:hidden}}.sb i{{display:block;height:100%}}
.sv{{text-align:right;font-weight:700;font-variant-numeric:tabular-nums}}.sep{{font-size:10px;color:#484F58;text-align:center;line-height:1}}
.pr{{display:grid;grid-template-columns:1fr auto;gap:0 8px;padding:4px 0;border-bottom:1px solid #161B22}}
.pn{{font-size:11.5px;color:#C9D1D9}}.pv{{font-size:13px;font-weight:700;text-align:right;font-variant-numeric:tabular-nums}}
.ps{{grid-column:1 / -1;font-size:10px;color:#6E7681}}
.anlg{{background:#161B22;border:1px solid #21262D;border-radius:10px;padding:11px 12px}}
.ah b{{display:block;font-size:13px}}.ah span{{display:block;font-size:10.5px;color:#8B949E;margin-top:2px}}
.nums{{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin-top:9px}}
.nums span{{display:block;font-size:10.5px;color:#8B949E}}.nums b{{font-size:17px;font-variant-numeric:tabular-nums}}
.range{{position:relative;height:16px;margin-top:10px}}.rl{{position:absolute;left:0;right:0;top:7px;height:3px;background:#30363D;border-radius:2px}}
.zero{{position:absolute;top:2px;width:1px;height:13px;background:#6E7681}}
.p10,.med{{position:absolute;top:2px;width:12px;height:12px;border-radius:50%;transform:translateX(-50%)}}
.p10{{background:#F85149}}.med{{background:#E6EDF3;box-shadow:0 0 0 2px #161B22}}
.rlab{{display:flex;justify-content:space-between;font-size:10px;color:#6E7681;margin-top:2px}}
.wp{{font-size:12.5px;line-height:1.5;padding:6px 0 6px 12px;border-left:2px solid #F0B429;margin:4px 0;color:#E6EDF3;word-break:keep-all}}
.muted{{font-size:11px;color:#6E7681}}
.foot{{margin-top:16px;padding-top:12px;border-top:1px solid #21262D;display:flex;justify-content:space-between;gap:10px;font-size:10.5px;color:#8B949E}}
.foot b{{color:#C9D1D9}}
</style></head><body><div id="card">
<div class="top"><div><div class="brand"><b>M</b>ACRO<b>M</b>ONITOR</div><div class="kicker">데일리 시황 · {d.month}/{d.day}({DOW[d.weekday()]}) 미국장</div></div>
<span class="pill" style="color:{COL[rk]};background:{BG[rk]};border-color:{COL[rk]}88">{E(rlabel)}</span></div>
<h1>{tx(r.get('headline'))}</h1>
<div class="one">{tx((r.get('regime') or {}).get('one_liner'))}</div>
<h2>시장</h2><div class="mkt">{market_cells(db.get('rows') or [])}</div>
<h2>오늘의 핵심</h2>{drivers}
<h2>튀어 나온 움직임</h2>{anomaly_rows(r.get('anomalies') or [])}
<div class="two"><div><h2>섹터 상·하위</h2>{sector_bars(db.get('sectors_top'), db.get('sectors_bottom'))}</div>
<div><h2>배관</h2>{plumbing_rows(db.get('plumbing') or {})}</div></div>
{analog_block(r.get('analog_stats') or [])}
<h2>관전 포인트</h2>{watch}
<div class="foot"><span>전문·근거·출처는 사이트에서</span><b>macromonitor.zbbg.kr/report</b></div>
</div></body></html>"""


def render_png(report, out):
    out = Path(out)
    hp = out.with_suffix('.html')
    hp.write_text(render_html(report), encoding='utf-8')
    return subprocess.run(['node', str(ROOT / 'scripts' / 'render_png.mjs'), str(hp), str(out)]).returncode == 0


if __name__ == '__main__':
    import json
    rep = json.load(open(sys.argv[1], encoding='utf-8'))
    sys.exit(0 if render_png(rep, sys.argv[2] if len(sys.argv) > 2 else 'daily.png') else 1)
