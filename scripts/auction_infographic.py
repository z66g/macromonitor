"""국채경매 결과(auction_results.json 레코드) → 한 장짜리 인포그래픽 HTML/PNG.

send_auction_telegram.py가 불러 사진으로 보낸다(한 장에 경매 최대 3건). 실패하면 기존 텍스트로 보낸다.
값은 레코드의 _analysis(TreasuryDirect 수치·6회 평균·등급)와 검증 통과한 요약(summary)의 총평·결론 줄만 사용.
  python3 scripts/auction_infographic.py 2026-11-25 out.png      # 그 날짜 이표채 경매로 시험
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
COL = {'strong': '#3FB950', 'neutral': '#F0B429', 'weak': '#F85149', None: '#8B949E'}
OVERALL = {'strong': ('#3FB950', '#0D3321'), 'average': ('#F0B429', '#2D1F00'), 'weak': ('#F85149', '#3D0000'),
           'disastrous': ('#F85149', '#3D0000'), 'tailed': ('#F85149', '#3D0000')}
TERM_KO = {'Year': '년', 'Month': '개월'}


def term_ko(r):
    t = re.sub(r'(\d+)-(Year|Month)', lambda m: m.group(1) + TERM_KO[m.group(2)], r.get('security_term', ''))
    kind = {'Note': '국채', 'Bond': '국채', 'TIPS': 'TIPS'}.get(r.get('security_type'), r.get('security_type', ''))
    reopen = ' (재발행)' if r.get('reopening') in (True, 'Yes') else ''
    return f'{t.replace(" ", " ")}물 {kind}{reopen}'


def overall(summary):
    m = re.search(r'총평\s*[:：]\s*([A-Za-z가-힣]+)', summary or '')
    word = (m.group(1) if m else '').strip()
    key = word.lower()
    col, bg = OVERALL.get(key, ('#8B949E', '#21262D'))
    return word or '—', col, bg


def conclusion(summary):
    for line in (summary or '').splitlines():
        m = re.match(r'\s*\d\.\s*결론\s*[:：]\s*(.+)', line)
        if m:
            return m.group(1).strip()
    lines = [x for x in (summary or '').splitlines() if x.strip()]
    return re.sub(r'^\s*\d\.\s*', '', lines[-1]).strip() if len(lines) > 1 else ''


def num(v, dec=2, suf=''):
    return f'{v:.{dec}f}{suf}' if isinstance(v, (int, float)) else '—'


def compare_bar(cur, avg, grade, unit, hi_good=True):
    """현재값 막대 + 6회 평균 눈금"""
    if not isinstance(cur, (int, float)) or not isinstance(avg, (int, float)):
        return ''
    top = max(cur, avg) * 1.25 or 1
    col = COL.get(grade, '#58A6FF') if grade else ('#58A6FF' if (cur >= avg) == hi_good else '#F0B429')
    return (f'<div class="cb"><i class="fill" style="width:{cur / top * 100:.0f}%;background:{col}"></i>'
            f'<i class="avg" style="left:{avg / top * 100:.0f}%"></i></div>'
            f'<div class="cbl"><span>6회 평균 {num(avg, 2 if unit == "x" else 1, unit)}</span>'
            f'<span style="color:{col}">{"+" if cur - avg >= 0 else "−"}{abs(cur - avg):.{2 if unit == "x" else 1}f}{unit if unit == "x" else "%p"}</span></div>')


def section(r, show_date=False):
    a = r.get('_analysis') or {}
    g = a.get('grade') or {}
    word, ocol, obg = overall(r.get('summary'))
    amt = (r.get('offering_amt') or 0) / 1e9
    tail = a.get('tail_bps')
    tail_txt = f'{tail:+.1f}bp' if isinstance(tail, (int, float)) else '—'
    tail_sub = (f'WI {num(a.get("wi_rate"), 3, "%")} → 낙찰 {num(a.get("high_yield"), 3, "%")}'
                if isinstance(a.get('wi_rate'), (int, float)) else f'낙찰 {num(a.get("high_yield"), 3, "%")}')
    shares = [('해외·기관(Indirect)', a.get('in_pct'), '#58A6FF'), ('직접(Direct)', a.get('di_pct'), '#A371F7'), ('딜러(PD)', a.get('pd_pct'), '#F0B429')]
    stack = ''.join(f'<i style="width:{v:.1f}%;background:{c}"></i>' for _, v, c in shares if isinstance(v, (int, float)))
    legend = ''.join(f'<span><b style="background:{c}"></b>{E(n)} {num(v, 1, "%")}</span>' for n, v, c in shares)
    score = a.get('score_pct')
    concl = conclusion(r.get('summary'))
    return f'''<section>
<div class="sh"><div><div class="st">{E(term_ko(r))} <span>${amt:,.0f}B</span></div>
<div class="sd">{E(date_label([r]) + " 경매 · ") if show_date else ""}CUSIP {E(r.get("cusip", ""))} · 만기 {E(str(r.get("maturity_date", ""))[:7].replace("-", "."))}</div></div>
<div class="ov" style="color:{ocol};background:{obg};border-color:{ocol}88">{E(word)}{f"<small>{score:.0f}점</small>" if isinstance(score, (int, float)) else ""}</div></div>
<div class="grid">
<div class="m"><div class="mn">Tail (낙찰 − 직전 WI)</div><div class="mv" style="color:{COL.get(g.get("tail"))}">{tail_txt}</div><div class="ms">{E(tail_sub)}</div>
<div class="ms2">＋ = 예상보다 높은 금리에 낙찰(수요 약함)</div></div>
<div class="m"><div class="mn">응찰률 (BTC)</div><div class="mv" style="color:{COL.get(g.get("btc"))}">{num(a.get("btc"), 2, "x")}</div>{compare_bar(a.get("btc"), a.get("btc_avg6"), g.get("btc"), "x")}</div>
<div class="m"><div class="mn">해외·기관 (Indirect)</div><div class="mv">{num(a.get("in_pct"), 1, "%")}</div>{compare_bar(a.get("in_pct"), a.get("in_avg6"), None, "%")}</div>
<div class="m"><div class="mn">딜러 인수 (PD)</div><div class="mv" style="color:{COL.get(g.get("pd"))}">{num(a.get("pd_pct"), 1, "%")}</div>{compare_bar(a.get("pd_pct"), a.get("pd_avg6"), g.get("pd"), "%", hi_good=False)}
<div class="ms2">낮을수록 실수요가 직접 소화</div></div>
</div>
<div class="mn" style="margin-top:12px">낙찰 구성</div><div class="stack">{stack}</div><div class="lg">{legend}</div>
{f'<div class="concl">{E(concl)}</div>' if concl else ''}
</section>'''


def date_label(records):
    ds = [dt.date.fromisoformat(x) for x in sorted({r['auction_date'] for r in records})]
    return ' · '.join(f'{x.month}/{x.day}({DOW[x.weekday()]})' for x in ds)


def render_html(records):
    dlab = date_label(records)
    records = sorted(records, key=lambda r: (r['auction_date'], r.get('security_term', '')))
    multi = len({r['auction_date'] for r in records}) > 1
    secs = ''.join(section(r, multi) for r in records)
    return f"""<!doctype html><html lang="ko"><head><meta charset="utf-8"><style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{background:#0D1117;font-family:"Noto Sans CJK KR","Noto Sans KR","Apple SD Gothic Neo",sans-serif;color:#E6EDF3}}
#card{{width:540px;padding:26px 24px 20px;background:radial-gradient(120% 45% at 100% 0%,#1C2230 0%,#0D1117 55%)}}
.brand{{font-size:12px;font-weight:800;letter-spacing:.14em;color:#8B949E}}.brand b{{color:#F0B429}}
h1{{font-size:24px;font-weight:800;margin-top:4px}}.dt{{font-size:12px;color:#8B949E;margin-top:2px}}
section{{margin-top:16px;padding:16px 16px 14px;background:#0B0F14;border:1px solid #21262D;border-radius:14px}}
.sh{{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}}
.st{{font-size:20px;font-weight:800}}.st span{{font-size:15px;color:#8B949E;font-weight:700;margin-left:4px}}
.sd{{font-size:10.5px;color:#6E7681;margin-top:3px}}
.ov{{font-size:15px;font-weight:800;padding:6px 14px;border-radius:999px;border:1px solid;white-space:nowrap;text-align:center}}
.ov small{{display:block;font-size:10px;font-weight:600;opacity:.85}}
.grid{{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:12px}}
.m{{background:#161B22;border:1px solid #21262D;border-radius:10px;padding:10px 11px}}
.mn{{font-size:11px;color:#8B949E}}.mv{{font-size:22px;font-weight:800;margin-top:2px;font-variant-numeric:tabular-nums}}
.ms{{font-size:11px;color:#C9D1D9;margin-top:2px;font-variant-numeric:tabular-nums}}.ms2{{font-size:9.5px;color:#6E7681;margin-top:4px;line-height:1.35}}
.cb{{position:relative;height:8px;background:#0B0F14;border-radius:4px;margin-top:7px}}
.cb .fill{{position:absolute;left:0;top:0;bottom:0;border-radius:4px}}
.cb .avg{{position:absolute;top:-3px;width:2px;height:14px;background:#E6EDF3;border-radius:1px}}
.cbl{{display:flex;justify-content:space-between;font-size:10px;color:#8B949E;margin-top:4px;font-variant-numeric:tabular-nums}}.cbl span:last-child{{font-weight:700}}
.stack{{display:flex;height:14px;border-radius:7px;overflow:hidden;margin-top:6px;background:#161B22}}.stack i{{display:block;height:100%}}
.lg{{display:flex;flex-wrap:wrap;gap:4px 12px;font-size:10.5px;color:#C9D1D9;margin-top:6px}}
.lg b{{display:inline-block;width:8px;height:8px;border-radius:2px;margin-right:4px}}
.concl{{margin-top:12px;font-size:12.5px;line-height:1.6;color:#E6EDF3;padding:9px 11px;border-left:2px solid #58A6FF;background:#161B22;border-radius:0 8px 8px 0;word-break:keep-all}}
.foot{{margin-top:16px;padding-top:12px;border-top:1px solid #21262D;display:flex;justify-content:space-between;gap:10px;font-size:10.5px;color:#8B949E}}
.foot b{{color:#C9D1D9}}
</style></head><body><div id="card">
<div class="brand"><b>M</b>ACRO<b>M</b>ONITOR</div><h1>국채경매 결과</h1><div class="dt">{E(dlab)} · 미 재무부 이표채</div>
{secs}
<div class="foot"><span>출처: TreasuryDirect · 6회 평균 = 같은 만기 직전 6회</span><b>macromonitor.zbbg.kr</b></div>
</div></body></html>"""


def render_png(records, out):
    out = Path(out)
    hp = out.with_suffix('.html')
    hp.write_text(render_html(records), encoding='utf-8')
    return subprocess.run(['node', str(ROOT / 'scripts' / 'render_png.mjs'), str(hp), str(out)]).returncode == 0


def caption_line(r):
    a = r.get('_analysis') or {}
    word = overall(r.get('summary'))[0]
    tail = a.get('tail_bps')
    return (f'{term_ko(r)} ${(r.get("offering_amt") or 0) / 1e9:,.0f}B — {word}'
            + (f' (tail {tail:+.1f}bp)' if isinstance(tail, (int, float)) else ''))


if __name__ == '__main__':
    import json
    d = json.load(open(ROOT / 'data' / 'auction_results.json', encoding='utf-8'))
    recs = [r for r in d['results'] if r['auction_date'] == sys.argv[1] and r.get('security_type') in ('Note', 'Bond', 'TIPS')]
    sys.exit(0 if recs and render_png(recs, sys.argv[2] if len(sys.argv) > 2 else 'auction.png') else 1)
