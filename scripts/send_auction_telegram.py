"""국채경매 결과 텔레그램 발송 — 요약이 완성됐고 아직 발송하지 않은 이표채만.

- 인포그래픽 사진(scripts/auction_infographic.py, 한 장에 최대 3건) + 짧은 캡션. 그림·사진 발송이 실패하면 기존 텍스트로

- 클라우드 에이전트가 summary를 커밋하면 auction-telegram.yml이 이 스크립트를 실행
- 발송 성공한 레코드에 telegram_sent=True 를 기록 → 중복 발송 방지 (워크플로가 커밋)
- Gemini/에이전트가 쓴 텍스트는 html.escape 후 삽입 (parse_mode=HTML 400 오류 방지)
- 4096자 제한을 넘으면 경매 단위로 나눠 여러 메시지로 발송
"""
import datetime
import html
import json
import os
import sys
import urllib.request

PATH = 'data/auction_results.json'
MAX_AGE_DAYS = 4          # 오래된 경매를 뒤늦게 요약해도 알림 폭탄이 되지 않도록
LIMIT = 3900

token = os.environ.get('TELEGRAM_BOT_TOKEN', '')
chat = os.environ.get('TELEGRAM_CHAT_ID', '')
if not token or not chat:
    sys.exit('TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID 없음')

with open(PATH, encoding='utf-8') as f:
    data = json.load(f)

today = datetime.date.today()
targets = [r for r in data['results']
           if r.get('security_type') in ('Note', 'Bond', 'TIPS')
           and r.get('summary') and not r.get('telegram_sent')
           and (today - datetime.date.fromisoformat(r['auction_date'])).days <= MAX_AGE_DAYS]
if not targets:
    print('발송 대상 없음')
    sys.exit(0)


def fmt(v, dec=2):
    return f'{v:.{dec}f}' if isinstance(v, (int, float)) else 'N/A'


def mark(g):
    return {'strong': '✅', 'neutral': '🟡', 'weak': '⚠️'}.get(g or '', '⚪')


def overall_emoji(summary):
    t = summary.lower()
    for word, e in (('disastrous', '🚨'), ('weak', '⚠️'), ('average', '😐'), ('strong', '💪')):
        if word in t:
            return e
    return '📊'


def block(r):
    an, gr = r['_analysis'], r['_analysis'].get('grade', {})
    lines = r['summary'].strip().splitlines()
    head = html.escape(lines[0]) if lines else ''
    out = [f"\n━━━ {html.escape(r['security_term'])} {r['security_type']}  ${fmt((r.get('offering_amt') or 0) / 1e9, 1)}B ━━━",
           f"{overall_emoji(r['summary'])} {head}"]
    if isinstance(an.get('tail_bps'), (int, float)):
        out.append(f"• Tail: {an['tail_bps']:+.1f}bp {mark(gr.get('tail'))}")
    out.append(f"• BTC: {fmt(an.get('btc'))}x (6avg {fmt(an.get('btc_avg6'))}x) {mark(gr.get('btc'))}")
    out.append(f"• Indirect: {fmt(an.get('in_pct'), 1)}% (6avg {fmt(an.get('in_avg6'), 1)}%)")
    out.append(f"• PD: {fmt(an.get('pd_pct'), 1)}% (6avg {fmt(an.get('pd_avg6'), 1)}%) {mark(gr.get('pd'))}")
    detail = html.escape('\n'.join(lines[1:]).strip())
    if detail:
        out.append(detail)
    return '\n'.join(out) + '\n'


def send(text):
    body = json.dumps({'chat_id': chat, 'text': text, 'parse_mode': 'HTML',
                       'disable_web_page_preview': True}).encode('utf-8')
    req = urllib.request.Request(f'https://api.telegram.org/bot{token}/sendMessage', data=body,
                                 headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=20) as resp:
        res = json.loads(resp.read())
    if not res.get('ok'):
        raise RuntimeError(f'Telegram 오류: {res}')


targets.sort(key=lambda r: (r['auction_date'], r['security_term']))
dates = sorted({r['auction_date'] for r in targets})
header = f"🏦 <b>국채경매 결과</b> | {' · '.join(dates)}\n"
footer = '\n🔗 macromonitor.zbbg.kr'

# 텍스트(대체용): 경매 단위로 메시지를 채우되 한도를 넘으면 다음 메시지로
def _split(recs):
    msgs, cur, members, grps = [], header, [], []
    for r in recs:
        b = block(r)
        if len(cur) + len(b) + len(footer) > LIMIT and members:
            msgs.append(cur + footer)
            grps.append(members)
            cur, members = header, []
        cur += b
        members.append(r)
    msgs.append(cur + footer)
    grps.append(members)
    return msgs, grps


def send_photo(members):
    """인포그래픽 사진 1장 — 성공하면 True, 실패하면 False(텍스트로 대체)"""
    try:
        import requests
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        from auction_infographic import render_png, caption_line, date_label
        png = os.path.join(os.environ.get('RUNNER_TEMP', '/tmp'), f"auction_{members[0]['auction_date']}_{members[0]['cusip']}.png")
        if not render_png(members, png):
            return False
        cap = (f"🏦 <b>국채경매 결과</b> · {date_label(members)}\n" + '\n'.join(html.escape(caption_line(r)) for r in members)
               + '\n<a href="https://macromonitor.zbbg.kr">macromonitor.zbbg.kr</a>')[:1000]
        with open(png, 'rb') as f:
            j = requests.post(f'https://api.telegram.org/bot{token}/sendPhoto', data={'chat_id': chat, 'caption': cap, 'parse_mode': 'HTML'},
                              files={'photo': (os.path.basename(png), f, 'image/png')}, timeout=60).json()
        if not j.get('ok'):
            print(f'sendPhoto 실패: {j}')
        return bool(j.get('ok'))
    except Exception as ex:  # noqa: BLE001
        print(f'인포그래픽 실패 — 텍스트로 대체: {ex}')
        return False


# 사진: 3건씩 한 장. 사진이 실패한 묶음만 기존 텍스트 메시지로
photo_groups = [targets[i:i + 3] for i in range(0, len(targets), 3)]
text_jobs = []
for members in photo_groups:
    if send_photo(members):
        for r in members:
            r['telegram_sent'] = True
        with open(PATH, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        print(f"✅ 사진 발송: {', '.join(r['security_term'] for r in members)}")
    else:
        text_jobs.append(members)
rest = [r for g in text_jobs for r in g]
messages, groups = _split(rest) if rest else ([], [])

sent = sum(1 for r in targets if r.get('telegram_sent'))
for text, members in zip(messages, groups):
    send(text)                       # 실패 시 예외 → 이 그룹부터 미표시로 남아 다음 실행에서 재시도
    for r in members:
        r['telegram_sent'] = True
        sent += 1
    with open(PATH, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False)

print(f'✅ 발송 완료: {sent}건 (텍스트 메시지 {len(messages)}개)')
