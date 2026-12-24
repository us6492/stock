"""
일봉 이동평균 종목 선별기 (KOSPI + KOSDAQ)

조건
  1. SMA25, SMA75 가 상승 중 (전일보다 높음)
  2. 종가 > SMA75
  3. 시가총액 >= 1조원
  4. SMA25 > SMA75

설치:  pip install -U finance-datareader pandas
실행:  python stock_screener.py
결과:  screener_result/report.html  (브라우저로 열기), 날짜별 CSV
"""

import html
import json
import os
import struct
import sys
import time
import zlib
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import FinanceDataReader as fdr

# ───────── 설정 (여기만 바꾸면 됨) ─────────
MIN_MARCAP = 1_000_000_000_000   # 시가총액 하한 (원)
INCLUDE_PREFERRED = False        # 우선주 포함 여부
CHART_DAYS = 120                 # 차트에 그릴 거래일 수
WORKERS = 6                      # 동시 다운로드 수 (차단되면 줄이기)
OPEN_BROWSER = "CI" not in os.environ   # 자동 실행 서버에서는 열지 않음
# ─────────────────────────────────────────

KST = timezone(timedelta(hours=9))
OUT = Path("screener_result")


LISTING_URL = ("https://raw.githubusercontent.com/FinanceData/fdr_krx_data_cache/"
               "master/data/listing/krx/{}.csv")


def number(df, col):
    if col not in df.columns:
        return pd.Series(float("nan"), index=df.index)
    return pd.to_numeric(df[col].astype(str).str.replace(",", ""), errors="coerce")


def read_listing():
    """KRX 서버에 접속하지 않고, GitHub에 저장된 날짜별 목록을 최신부터 찾음."""
    fallback, last_error = None, None
    for back in range(30):
        day = (datetime.now(KST) - timedelta(days=back)).strftime("%Y-%m-%d")
        try:
            df = pd.read_csv(LISTING_URL.format(day), dtype={"Code": str})
        except Exception as e:
            last_error = e
            continue
        if number(df, "Marcap").notna().mean() > 0.5:
            return df, day
        # 시가총액이 빈 파일: 상장주식수가 있으면 예비용으로 보관
        if fallback is None and number(df, "Stocks").notna().any():
            fallback = (df, day)
    if fallback:
        return fallback
    sys.exit(f"종목 목록을 받지 못했습니다: {last_error}")


def load_universe():
    df, day = read_listing()
    print(f"종목 목록 {day}: {len(df)}행")
    df["Code"] = df["Code"].astype(str).str.zfill(6)
    df["Marcap"] = number(df, "Marcap")
    df["Stocks"] = number(df, "Stocks")
    df = df[~df["Market"].astype(str).str.upper().str.contains("KONEX")].copy()
    if not INCLUDE_PREFERRED:
        df = df[df["Code"].str.endswith("0")].copy()
    note = f"종목 목록 기준: {day}"
    return df[["Code", "Name", "Market", "Marcap", "Stocks"]].reset_index(drop=True), note


LAST_ERROR = []


def fetch_price(code, start):
    for attempt in range(3):
        try:
            df = fdr.DataReader(f"NAVER:{code}", start)
            if df is not None and len(df):
                return df
        except Exception as e:
            LAST_ERROR[:] = [repr(e)[:500]]
        time.sleep(1 + attempt)
    return None


def drop_unfinished_bar(df):
    """장 마감 전에 실행하면 오늘 봉은 미완성이므로 제외."""
    now = datetime.now(KST)
    if df.index[-1].date() == now.date() and (now.hour, now.minute) < (15, 40):
        return df.iloc[:-1]
    return df


def check_price_source():
    """시세 서버가 막혀 있으면 수천 번 시도하기 전에 원인을 남기고 중단."""
    start = (datetime.now(KST) - timedelta(days=20)).strftime("%Y-%m-%d")
    if fetch_price("005930", start) is None:
        sys.exit(f"네이버 시세를 받지 못했습니다: {LAST_ERROR}")
    print("네이버 시세 접속 확인")


def download(codes, start):
    """여러 종목의 일봉을 동시에 수집. (성공분, 실패 종목)"""
    prices, failed = {}, []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        jobs = {pool.submit(fetch_price, c, start): c for c in codes}
        for i, job in enumerate(as_completed(jobs), 1):
            code, df = jobs[job], job.result()
            if df is not None:
                df = drop_unfinished_bar(df)
            if df is None or df.empty:
                failed.append(code)
            else:
                prices[code] = df
            if i % 200 == 0:
                print(f"  {i}/{len(jobs)}", flush=True)
    return prices, failed


def apply_marcap(universe):
    """시총이 비어 있으면 (최근 종가 x 상장주식수)로 계산한 뒤 하한 적용."""
    empty = universe["Marcap"].isna() & (universe["Stocks"] > 0)
    failed = []
    if empty.any():
        print(f"시가총액 직접 계산: {empty.sum()}종목 종가 수집 중...")
        start = (datetime.now(KST) - timedelta(days=20)).strftime("%Y-%m-%d")
        recent, failed = download(universe.loc[empty, "Code"], start)
        close = universe["Code"].map({c: d["Close"].iloc[-1] for c, d in recent.items()})
        universe.loc[empty, "Marcap"] = close[empty] * universe.loc[empty, "Stocks"]
    passed = universe[universe["Marcap"] >= MIN_MARCAP].reset_index(drop=True)
    if passed.empty:
        sys.exit(f"시총 조건을 통과한 종목이 없습니다. 종가 수신 실패 {len(failed)}종목.")
    return passed, len(failed)


def evaluate(df):
    """지표 계산 + 날짜별 조건 충족 여부."""
    df = df[df["Close"] > 0].copy()
    for n in (5, 25, 75):
        df[f"SMA{n}"] = df["Close"].rolling(n).mean()
    ok = (df["Close"] > df["SMA75"]) & (df["SMA25"] > df["SMA75"])
    for n in (25, 75):
        s = df[f"SMA{n}"]
        ok &= s > s.shift(1)
    df["OK"] = ok
    return df


def streak(flags):
    """최근일부터 거꾸로, 조건이 연속으로 유지된 거래일 수."""
    count = 0
    for v in reversed(flags.tolist()):
        if not v:
            break
        count += 1
    return count


def sparkline(df, w=320, h=110):
    d = df.tail(CHART_DAYS)
    cols = ["Close", "SMA5", "SMA25", "SMA75"]
    lo, hi = d[cols].min().min(), d[cols].max().max()
    span = (hi - lo) or 1
    step = w / max(len(d) - 1, 1)
    lines = []
    for col, cls in zip(cols, ["c", "s5", "s25", "s75"]):
        pts = " ".join(
            f"{i * step:.1f},{h - 4 - (v - lo) / span * (h - 8):.1f}"
            for i, v in enumerate(d[col]) if pd.notna(v)
        )
        lines.append(f'<polyline class="{cls}" points="{pts}"/>')
    return f'<svg viewBox="0 0 {w} {h}" preserveAspectRatio="none">{"".join(lines)}</svg>'


def screen():
    OUT.mkdir(exist_ok=True)
    universe, note = load_universe()
    check_price_source()
    universe, no_marcap = apply_marcap(universe)
    print(f"시총 조건 통과: {len(universe)}종목. 일봉 수집 중...")

    start = (datetime.now(KST) - timedelta(days=450)).strftime("%Y-%m-%d")
    prices, failed = download(universe["Code"], start)
    if not prices:
        sys.exit("일봉 데이터를 하나도 받지 못했습니다. 네트워크를 확인하세요.")
    base_date = max(df.index[-1] for df in prices.values())

    rows, short, halted = [], 0, 0
    for u in universe.itertuples():
        if u.Code not in prices:
            continue
        raw = prices[u.Code]
        # 거래정지 종목 제외
        if raw.index[-1] < base_date or raw["Volume"].iloc[-1] == 0:
            halted += 1
            continue
        df = evaluate(raw)
        # 상장한 지 얼마 안 돼 75일선을 판정할 수 없는 종목
        if len(df) < 76:
            short += 1
            continue
        if not df["OK"].iloc[-1]:
            continue
        last, prev = df.iloc[-1], df.iloc[-2]
        rows.append({
            "code": u.Code,
            "name": u.Name,
            "market": u.Market,
            "marcap": u.Marcap / 1e12,
            "close": last["Close"],
            "change": (last["Close"] / prev["Close"] - 1) * 100,
            "gap75": (last["Close"] / last["SMA75"] - 1) * 100,
            "days": streak(df["OK"]),
            "chart": sparkline(df),
        })

    rows.sort(key=lambda r: (r["days"], -r["marcap"]))
    stats = {
        "date": base_date.strftime("%Y-%m-%d"),
        "universe": len(universe),
        "failed": len(failed) + no_marcap,
        "halted": halted,
        "short": short,
        "note": note,
    }
    return rows, stats


PAGE = """<!DOCTYPE html>
<html lang="ko"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>종목선별 __DATE__</title>
<meta name="theme-color" content="#0f1115">
<link rel="manifest" href="manifest.webmanifest">
<link rel="icon" href="icon-192.png">
<style>
:root{--bg:#f5f6f8;--card:#fff;--fg:#16181d;--sub:#6b7280;--line:#e5e7eb}
@media(prefers-color-scheme:dark){:root{--bg:#0f1115;--card:#181b21;--fg:#e8eaed;--sub:#9aa0aa;--line:#2a2e37}}
body{margin:0;padding:16px;background:var(--bg);color:var(--fg);font-family:system-ui,"Malgun Gothic",sans-serif}
h1{font-size:20px;margin:0 0 4px}.sub{color:var(--sub);font-size:13px;margin:2px 0}
.bar{display:flex;gap:8px;flex-wrap:wrap;margin:14px 0}
input,select{padding:8px;border:1px solid var(--line);border-radius:8px;background:var(--card);color:var(--fg);font-size:14px}
#grid{display:grid;gap:12px;grid-template-columns:repeat(auto-fill,minmax(280px,1fr))}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:12px;text-decoration:none;color:inherit}
.row{display:flex;justify-content:space-between;align-items:baseline;gap:8px}
.name{font-weight:700}.up{color:#e5383b}.down{color:#2f6fed}
.new{background:#e5383b;color:#fff;border-radius:4px;font-size:11px;padding:1px 5px;margin-left:4px}
svg{width:100%;height:110px;margin-top:8px}
polyline{fill:none;stroke-width:1.2;vector-effect:non-scaling-stroke}
.c{stroke:var(--fg)}.s5{stroke:#f59e0b}.s25{stroke:#10b981}.s75{stroke:#8b5cf6;stroke-width:2}
.key b{margin-right:10px;font-weight:600}
</style></head><body>
<h1>이평선 상승 종목 __COUNT__개</h1>
<p class="sub">기준일 __DATE__ · 시총 조건 통과 __UNIVERSE__종목 중 · 신규 __NEW__개</p>
<p class="sub">제외: 수신 실패 __FAILED__ · 거래정지 __HALTED__ · 상장기간 부족 __SHORT__</p>
<p class="sub">__NOTE__</p>
<p class="sub key"><b>━ 종가</b><b style="color:#f59e0b">━ 5일</b><b style="color:#10b981">━ 25일</b><b style="color:#8b5cf6">━ 75일</b></p>
<div class="bar">
<input id="q" placeholder="종목명 검색">
<select id="sort">
<option value="days">최근 진입순</option>
<option value="marcap">시가총액순</option>
<option value="gap">75일선에 가까운순</option>
<option value="change">등락률순</option>
</select>
<label class="sub"><input type="checkbox" id="only"> 신규만</label>
</div>
<div id="grid">__CARDS__</div>
<script>
const grid=document.getElementById('grid'),q=document.getElementById('q'),
sort=document.getElementById('sort'),only=document.getElementById('only');
function render(){
  const k=sort.value,desc=(k==='marcap'||k==='change'),cards=[...grid.children];
  cards.sort((a,b)=>desc?b.dataset[k]-a.dataset[k]:a.dataset[k]-b.dataset[k]);
  cards.forEach(c=>{
    const hit=c.dataset.name.toLowerCase().includes(q.value.toLowerCase());
    c.style.display=hit&&(!only.checked||c.dataset.days==='1')?'':'none';
    grid.appendChild(c);
  });
}
[q,sort,only].forEach(e=>e.addEventListener('input',render));
// 앱을 다시 열었을 때 10분 이상 지났으면 새 결과를 불러옴
const loaded=Date.now();
document.addEventListener('visibilitychange',()=>{
  if(!document.hidden&&Date.now()-loaded>600000) location.reload();
});
</script></body></html>"""


def card(r):
    cls = "up" if r["change"] > 0 else "down" if r["change"] < 0 else ""
    badge = '<span class="new">신규</span>' if r["days"] == 1 else ""
    name = html.escape(str(r["name"]))
    url = f"https://finance.naver.com/item/main.naver?code={r['code']}"
    return (
        f'<a class="card" href="{url}" target="_blank" data-name="{name}" data-days="{r["days"]}" '
        f'data-marcap="{r["marcap"]}" data-gap="{r["gap75"]}" data-change="{r["change"]}">'
        f'<div class="row"><span class="name">{name}{badge}</span>'
        f'<span class="{cls}">{r["close"]:,.0f}원 {r["change"]:+.2f}%</span></div>'
        f'<div class="row sub"><span>{r["code"]} · {r["market"]} · {r["marcap"]:,.1f}조</span>'
        f'<span>75선 +{r["gap75"]:.1f}% · {r["days"]}일째</span></div>'
        f'{r["chart"]}</a>'
    )


def make_icon(size):
    """앱 아이콘(PNG): 어두운 바탕에 우상향하는 두 선."""
    def height(points, x):
        for (x0, y0), (x1, y1) in zip(points, points[1:]):
            if x0 <= x <= x1:
                return y0 + (y1 - y0) * (x - x0) / (x1 - x0)
        return None

    lines = [
        ([(.20, .60), (.38, .46), (.52, .54), (.80, .26)], (229, 56, 59), .040),
        ([(.20, .74), (.50, .66), (.80, .50)], (139, 92, 246), .032),
    ]
    raw = bytearray()
    for j in range(size):
        raw.append(0)
        for i in range(size):
            x, y, color = i / size, j / size, (15, 17, 21)
            for points, rgb, thick in lines:
                h = height(points, x)
                if h is not None and abs(y - h) < thick:
                    color = rgb
            raw.extend(color)

    def chunk(kind, data):
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data)))

    return (b"\x89PNG\r\n\x1a\n"
            + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(bytes(raw), 9))
            + chunk(b"IEND", b""))


def save_web(page):
    """휴대폰에 앱처럼 설치할 수 있는 웹 폴더 생성."""
    web = OUT / "web"
    web.mkdir(exist_ok=True)
    (web / "index.html").write_text(page, encoding="utf-8")
    icons = []
    for size in (192, 512):
        (web / f"icon-{size}.png").write_bytes(make_icon(size))
        icons.append({"src": f"icon-{size}.png", "sizes": f"{size}x{size}",
                      "type": "image/png", "purpose": "any"})
    manifest = {
        "name": "종목선별", "short_name": "종목선별",
        "id": "./", "start_url": "./", "scope": "./",
        "display": "standalone",
        "background_color": "#0f1115", "theme_color": "#0f1115",
        "icons": icons,
    }
    (web / "manifest.webmanifest").write_text(
        json.dumps(manifest, ensure_ascii=False), encoding="utf-8")


def save(rows, stats):
    page = PAGE
    values = {
        "DATE": stats["date"],
        "COUNT": len(rows),
        "UNIVERSE": stats["universe"],
        "NEW": sum(r["days"] == 1 for r in rows),
        "FAILED": stats["failed"],
        "HALTED": stats["halted"],
        "SHORT": stats["short"],
        "NOTE": stats["note"],
    }
    for k, v in values.items():
        page = page.replace(f"__{k}__", str(v))
    page = page.replace("__CARDS__", "".join(card(r) for r in rows))

    report = OUT / "report.html"
    report.write_text(page, encoding="utf-8")
    save_web(page)
    table = pd.DataFrame(rows, columns=["code", "name", "market", "marcap", "close",
                                        "change", "gap75", "days", "chart"])
    table.drop(columns="chart").round(2).to_csv(
        OUT / f"{stats['date']}.csv", index=False, encoding="utf-8-sig")
    return report


if __name__ == "__main__":
    rows, stats = screen()
    report = save(rows, stats)
    print(f"\n기준일 {stats['date']}: {len(rows)}종목 선별 → {report.resolve()}")
    if OPEN_BROWSER:
        webbrowser.open(report.resolve().as_uri())
