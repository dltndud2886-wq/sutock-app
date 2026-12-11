import os
import re
import json
import gzip
import time
import math
import datetime
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import numpy as np
import pandas as pd
import yfinance as yf

try:
    import FinanceDataReader as fdr
except Exception:
    fdr = None

DB_PATH = "sutock_db.json.gz"
INDEX_PATH = "sutock_index.json.gz"
XLSX_PATH = "sutock_summary.xlsx"
CACHE_META_PATH = ".sutock_fin_cache.json"

OPENDART_API_KEY = os.environ.get("OPENDART_API_KEY", "").strip()
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
}


def safe_float(val, default=None):
    try:
        if val is None:
            return default
        if isinstance(val, (list, tuple, pd.Series, np.ndarray)):
            if len(val) == 0:
                return default
            val = val.iloc[-1] if isinstance(val, pd.Series) else val[-1]
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return default
        return f
    except Exception:
        return default


def sanitize_for_json(obj):
    if isinstance(obj, dict):
        return {str(k): sanitize_for_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [sanitize_for_json(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        f = float(obj)
        return None if (math.isnan(f) or math.isinf(f)) else round(f, 4)
    if isinstance(obj, (pd.Timestamp, datetime.date, datetime.datetime)):
        return str(obj)[:10]
    return obj


def load_existing_db():
    if not os.path.exists(DB_PATH):
        return {}
    try:
        with gzip.open(DB_PATH, "rt", encoding="utf-8") as f:
            data = json.load(f)
        stocks = data.get("stocks", [])
        if isinstance(stocks, list):
            return {s["ticker"]: s for s in stocks if isinstance(s, dict) and s.get("ticker")}
        if isinstance(stocks, dict):
            return stocks
    except Exception as e:
        print(f"[WARN] 기존 DB 로드 실패: {e}")
    return {}


def get_universe(existing_map):
    universe = {}
    for tk, item in existing_map.items():
        universe[tk] = {
            "ticker": tk,
            "name": item.get("name", tk),
            "market": item.get("market", "KR" if tk.endswith((".KS", ".KQ")) else "US"),
        }

    # 대표 기본 종목 (FDR 실패 시에도 항상 보장)
    defaults = [
        ("005930.KS", "삼성전자", "KR"),
        ("000660.KS", "SK하이닉스", "KR"),
        ("373220.KS", "LG에너지솔루션", "KR"),
        ("207940.KS", "삼성바이오로직스", "KR"),
        ("005380.KS", "현대차", "KR"),
        ("000270.KS", "기아", "KR"),
        ("068270.KS", "셀트리온", "KR"),
        ("035420.KS", "NAVER", "KR"),
        ("035720.KS", "카카오", "KR"),
        ("105560.KS", "KB금융", "KR"),
        ("055550.KS", "신한지주", "KR"),
        ("012450.KS", "한화에어로스페이스", "KR"),
        ("042660.KS", "한화오션", "KR"),
        ("247540.KQ", "에코프로비엠", "KR"),
        ("196170.KQ", "알테오젠", "KR"),
        ("NVDA", "엔비디아", "US"),
        ("AAPL", "애플", "US"),
        ("MSFT", "마이크로소프트", "US"),
        ("GOOGL", "알파벳 A", "US"),
        ("AMZN", "아마존", "US"),
        ("META", "메타 플랫폼스", "US"),
        ("TSLA", "테슬라", "US"),
        ("AVGO", "브로드컴", "US"),
        ("MU", "마이크론 테크놀로지", "US"),
        ("AMD", "AMD", "US"),
        ("TSM", "TSMC", "US"),
        ("NFLX", "넷플릭스", "US"),
        ("PLTR", "팔란티어", "US"),
    ]
    for tk, nm, mk in defaults:
        if tk not in universe:
            universe[tk] = {"ticker": tk, "name": nm, "market": mk}

    if fdr is not None:
        try:
            krx = fdr.StockListing("KRX")
            if krx is not None and not krx.empty:
                if "Marcap" in krx.columns:
                    krx = krx.sort_values("Marcap", ascending=False).head(450)
                for _, row in krx.iterrows():
                    code = str(row.get("Code", "")).strip()
                    name = str(row.get("Name", code)).strip()
                    mkt_raw = str(row.get("Market", "KOSPI")).upper()
                    if not code or len(code) != 6 or not code.isdigit():
                        continue
                    suffix = ".KQ" if "KOSDAQ" in mkt_raw else ".KS"
                    tk = f"{code}{suffix}"
                    universe[tk] = {"ticker": tk, "name": name, "market": "KR"}
        except Exception as e:
            print(f"[WARN] KRX 목록 조회 생략: {e}")

        try:
            sp500 = fdr.StockListing("S&P500")
            if sp500 is not None and not sp500.empty:
                for _, row in sp500.head(480).iterrows():
                    sym = str(row.get("Symbol", "")).strip().replace(".", "-")
                    nm = str(row.get("Name", sym)).strip()
                    if sym:
                        universe.setdefault(sym, {"ticker": sym, "name": nm, "market": "US"})
        except Exception as e:
            print(f"[WARN] S&P500 목록 조회 생략: {e}")

    return list(universe.values())


def fetch_macro_snapshot():
    symbols = {
        "SP500": "^GSPC",
        "NASDAQ": "^IXIC",
        "KOSPI": "^KS11",
        "KOSDAQ": "^KQ11",
        "VIX": "^VIX",
        "USDKRW": "KRW=X",
        "US10Y": "^TNX",
        "WTI": "CL=F",
    }
    macro = {}
    for key, sym in symbols.items():
        try:
            df = yf.download(sym, period="5d", interval="1d", progress=False, auto_adjust=False)
            if df is None or df.empty:
                continue
            close_col = df["Close"]
            if isinstance(close_col, pd.DataFrame):
                close_col = close_col.iloc[:, 0]
            closes = [safe_float(x) for x in close_col.dropna().tolist()]
            closes = [c for c in closes if c is not None and c > 0]
            if not closes:
                continue
            cur = closes[-1]
            prev = closes[-2] if len(closes) >= 2 else cur
            chg = ((cur - prev) / prev * 100.0) if prev > 0 else 0.0
            macro[key] = {"value": round(cur, 4), "changePct": round(chg, 2)}
        except Exception as e:
            print(f"[WARN] 매크로 {key} 실패: {e}")

    if "USDKRW" not in macro:
        try:
            r = requests.get("https://open.er-api.com/v6/latest/USD", timeout=6).json()
            krw = safe_float(r.get("rates", {}).get("KRW"))
            if krw and krw > 900:
                macro["USDKRW"] = {"value": round(krw, 2), "changePct": 0.0}
        except Exception:
            pass
    return macro


def fetch_macro_news():
    releases = []
    rss_urls = [
        ("https://news.google.com/rss/search?q=FOMC+OR+%EA%B8%B0%EC%A4%80%EA%B8%88%EB%A6%AC+OR+%ED%99%98%EC%9C%A8&hl=ko&gl=KR&ceid=KR:ko", "매크로·금리 속보"),
        ("https://news.google.com/rss/search?q=Federal+Reserve+OR+CPI+OR+inflation&hl=en-US&gl=US&ceid=US:en", "글로벌 경제지표"),
    ]
    for url, tag in rss_urls:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=8)
            if resp.status_code != 200:
                continue
            root = ET.fromstring(resp.text)
            for item in root.findall(".//item")[:5]:
                title = (item.findtext("title") or "").strip()
                link = (item.findtext("link") or "#").strip()
                pub_raw = (item.findtext("pubDate") or "").strip()
                dt_str = datetime.date.today().isoformat()
                if pub_raw:
                    try:
                        parsed = pd.to_datetime(pub_raw)
                        dt_str = parsed.strftime("%Y-%m-%d")
                    except Exception:
                        pass
                if title:
                    releases.append({"title": title, "pubDate": dt_str, "tag": tag, "link": link})
        except Exception as e:
            print(f"[WARN] 매크로 뉴스 수집 지연: {e}")

    releases.sort(key=lambda x: x.get("pubDate", ""), reverse=True)
    return releases[:8]


def compute_rsi(closes, period=14):
    if len(closes) <= period:
        return 50
    diffs = np.diff(closes)
    gains = np.where(diffs > 0, diffs, 0.0)
    losses = np.where(diffs < 0, -diffs, 0.0)
    avg_gain = np.mean(gains[:period])
    avg_loss = np.mean(losses[:period])
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100
    rs = avg_gain / avg_loss
    return int(round(100 - (100 / (1 + rs))))


def download_candles_batch(tickers, period="5y"):
    result = {}
    chunk_size = 80
    for i in range(0, len(tickers), chunk_size):
        chunk = tickers[i : i + chunk_size]
        try:
            df = yf.download(
                chunk,
                period=period,
                interval="1d",
                group_by="ticker",
                progress=False,
                threads=True,
                auto_adjust=True,
            )
            if df is None or df.empty:
                continue

            if len(chunk) == 1:
                tk = chunk[0]
                sub = df.dropna(subset=["Close"])
                bars = []
                for idx, r in sub.iterrows():
                    c = safe_float(r.get("Close"))
                    if not c or c <= 0:
                        continue
                    o = safe_float(r.get("Open"), c)
                    h = safe_float(r.get("High"), c)
                    l = safe_float(r.get("Low"), c)
                    v = int(safe_float(r.get("Volume"), 0) or 0)
                    bars.append([str(idx)[:10], round(o, 2), round(h, 2), round(l, 2), round(c, 2), v])
                if bars:
                    result[tk] = bars
            else:
                avail = set(df.columns.get_level_values(0))
                for tk in chunk:
                    if tk not in avail:
                        continue
                    sub = df[tk].dropna(subset=["Close"])
                    bars = []
                    for idx, r in sub.iterrows():
                        c = safe_float(r.get("Close"))
                        if not c or c <= 0:
                            continue
                        o = safe_float(r.get("Open"), c)
                        h = safe_float(r.get("High"), c)
                        l = safe_float(r.get("Low"), c)
                        v = int(safe_float(r.get("Volume"), 0) or 0)
                        bars.append([str(idx)[:10], round(o, 2), round(h, 2), round(l, 2), round(c, 2), v])
                    if bars:
                        result[tk] = bars
        except Exception as e:
            print(f"[WARN] 일봉 배치 {i} 실패: {e}")
    return result


def extract_financial_rows(stmt, bs, cf, is_quarterly=False, price=None, shares=None):
    if stmt is None or stmt.empty:
        return []
    cols = sorted(list(stmt.columns))
    rows = []
    scale = 1e12  # 조 단위 통일

    def pick(df, names, col):
        if df is None or df.empty or col not in df.columns:
            return None
        for nm in names:
            if nm in df.index:
                v = safe_float(df.loc[nm, col])
                if v is not None:
                    return v
        return None

    for col in cols:
        dt_str = str(col)[:10]
        rev = pick(stmt, ["Total Revenue", "Operating Revenue"], col)
        op_inc = pick(stmt, ["Operating Income", "EBIT"], col)
        net_inc = pick(stmt, ["Net Income", "Net Income Common Stockholders"], col)
        gp = pick(stmt, ["Gross Profit"], col)
        sga = pick(stmt, ["Selling General And Administration"], col)
        eps = pick(stmt, ["Diluted EPS", "Basic EPS"], col)

        assets = pick(bs, ["Total Assets"], col)
        liab = pick(bs, ["Total Liabilities Net Minority Interest", "Total Liab"], col)
        equity = pick(bs, ["Stockholders Equity", "Total Stockholder Equity", "Common Stock Equity"], col)
        cur_a = pick(bs, ["Current Assets", "Total Current Assets"], col)
        cur_l = pick(bs, ["Current Liabilities", "Total Current Liabilities"], col)
        cash = pick(bs, ["Cash And Cash Equivalents"], col)
        debt = pick(bs, ["Total Debt"], col)
        intang = pick(bs, ["Goodwill And Other Intangible Assets", "Intangible Assets"], col) or 0.0

        ocf = pick(cf, ["Operating Cash Flow", "Total Cash From Operating Activities"], col)
        capex = pick(cf, ["Capital Expenditure"], col) or 0.0
        fcf = pick(cf, ["Free Cash Flow"], col)
        if fcf is None and ocf is not None:
            fcf = ocf - abs(capex)

        ann_mult = 4.0 if is_quarterly else 1.0
        opm = (op_inc / rev * 100.0) if (op_inc is not None and rev and rev > 0) else None
        gpm = (gp / rev * 100.0) if (gp is not None and rev and rev > 0) else None
        sga_ratio = (sga / rev * 100.0) if (sga is not None and rev and rev > 0) else None
        debt_ratio = (liab / equity * 100.0) if (liab is not None and equity and equity > 0) else None
        cur_ratio = (cur_a / cur_l * 100.0) if (cur_a is not None and cur_l and cur_l > 0) else None
        roe = (net_inc * ann_mult / equity * 100.0) if (net_inc is not None and equity and equity > 0) else None

        invested = None
        if equity is not None and debt is not None:
            invested = equity + debt - (cash or 0.0)
        elif assets is not None and cur_l is not None:
            invested = assets - cur_l
        roic = (op_inc * 0.78 * ann_mult / invested * 100.0) if (op_inc is not None and invested and invested > 0) else None

        rps = (rev * ann_mult / shares) if (rev is not None and shares and shares > 0) else None
        tbv = ((equity - intang) / shares) if (equity is not None and shares and shares > 0) else None
        per = (price / (eps * ann_mult)) if (price and eps and eps > 0) else None
        pbr = (price / tbv) if (price and tbv and tbv > 0) else None
        psr = (price / rps) if (price and rps and rps > 0) else None

        rows.append({
            "date": dt_str,
            "revenue": round(rev / scale, 2) if rev is not None else None,
            "opIncome": round(op_inc / scale, 2) if op_inc is not None else None,
            "netIncome": round(net_inc / scale, 2) if net_inc is not None else None,
            "eps": round(eps, 2) if eps is not None else None,
            "per": round(per, 1) if per is not None else None,
            "pbr": round(pbr, 2) if pbr is not None else None,
            "psr": round(psr, 2) if psr is not None else None,
            "debtRatio": round(debt_ratio, 1) if debt_ratio is not None else None,
            "currentRatio": round(cur_ratio, 1) if cur_ratio is not None else None,
            "opm": round(opm, 1) if opm is not None else None,
            "rps": round(rps, 1) if rps is not None else None,
            "gpm": round(gpm, 1) if gpm is not None else None,
            "sgaRatio": round(sga_ratio, 1) if sga_ratio is not None else None,
            "tbv": round(tbv, 1) if tbv is not None else None,
            "roe": round(roe, 1) if roe is not None else None,
            "roic": round(roic, 1) if roic is not None else None,
            "fcf": round(fcf / scale, 2) if fcf is not None else None,
        })
    return rows


def fetch_fundamentals_worker(item, price):
    tk = item["ticker"]
    out = {
        "marketCap": None,
        "per": None,
        "forwardPer": None,
        "pbr": None,
        "psr": None,
        "roe": None,
        "roic": None,
        "opm": None,
        "debtRatio": None,
        "dividendYield": 0.0,
        "analyst": None,
        "financials": {"annual": [], "quarterly": []},
        "news": [],
    }
    try:
        t = yf.Ticker(tk)
        info = t.info or {}
        shares = safe_float(info.get("sharesOutstanding"))
        mcap = safe_float(info.get("marketCap"))
        if not mcap and shares and price:
            mcap = shares * price
        out["marketCap"] = mcap

        per = safe_float(info.get("trailingPE"))
        fper = safe_float(info.get("forwardPE"))
        pbr = safe_float(info.get("priceToBook"))
        psr = safe_float(info.get("priceToSalesTrailing12Months"))
        roe = safe_float(info.get("returnOnEquity"))
        opm = safe_float(info.get("operatingMargins"))
        d2e = safe_float(info.get("debtToEquity"))

        out["per"] = round(per, 1) if per and per > 0 else None
        out["forwardPer"] = round(fper, 1) if fper and fper > 0 else None
        out["pbr"] = round(pbr, 2) if pbr and pbr > 0 else None
        out["psr"] = round(psr, 2) if psr and psr > 0 else None
        out["roe"] = round(roe * 100.0, 1) if roe is not None else None
        out["opm"] = round(opm * 100.0, 1) if opm is not None else None
        out["debtRatio"] = round(d2e, 1) if d2e is not None else None

        div_rate = safe_float(info.get("dividendRate"))
        if div_rate and price and price > 0:
            out["dividendYield"] = round((div_rate / price) * 100.0, 2)
        else:
            dy = safe_float(info.get("dividendYield"))
            if dy and dy > 0:
                out["dividendYield"] = round(dy if dy < 20 else dy / 100.0, 2)

        t_mean = safe_float(info.get("targetMeanPrice"))
        t_low = safe_float(info.get("targetLowPrice"))
        t_high = safe_float(info.get("targetHighPrice"))
        t_cnt = info.get("numberOfAnalystOpinions")
        if t_mean and t_mean > 0:
            out["analyst"] = {
                "low": t_low or round(t_mean * 0.85, 2),
                "avg": t_mean,
                "high": t_high or round(t_mean * 1.2, 2),
                "count": int(t_cnt) if t_cnt else None,
            }

        ann = extract_financial_rows(t.financials, t.balance_sheet, t.cashflow, False, price, shares)
        qtr = extract_financial_rows(t.quarterly_financials, t.quarterly_balance_sheet, t.quarterly_cashflow, True, price, shares)
        out["financials"] = {"annual": ann[-5:], "quarterly": qtr[-20:]}
        if ann:
            last_a = ann[-1]
            if out["roic"] is None and last_a.get("roic") is not None:
                out["roic"] = last_a["roic"]
            if out["roe"] is None and last_a.get("roe") is not None:
                out["roe"] = last_a["roe"]
            if out["opm"] is None and last_a.get("opm") is not None:
                out["opm"] = last_a["opm"]
            if out["debtRatio"] is None and last_a.get("debtRatio") is not None:
                out["debtRatio"] = last_a["debtRatio"]

        raw_news = getattr(t, "news", None) or []
        parsed_news = []
        for n in raw_news[:4]:
            content = n.get("content") if isinstance(n.get("content"), dict) else n
            title = content.get("title") or n.get("title")
            link = (content.get("canonicalUrl") or {}).get("url") or n.get("link") or "#"
            pub = str(content.get("pubDate") or "")[:10]
            src = (content.get("provider") or {}).get("displayName") or n.get("publisher") or "뉴스"
            if title:
                parsed_news.append({"title": title, "date": pub, "source": src, "link": link})
        out["news"] = parsed_news
    except Exception:
        pass
    return tk, out


def main():
    t0 = time.time()
    today_str = datetime.date.today().isoformat()
    existing_map = load_existing_db()
    universe = get_universe(existing_map)
    print(f"[INFO] 대상 유니버스: {len(universe)}종목")

    macro = fetch_macro_snapshot()
    releases = fetch_macro_news()

    # 기존 일봉 재사용 + 최근 14일 증분 업데이트 (액면분할 괴리 시 5년 전체 재수집)
    need_full = []
    need_inc = []
    for item in universe:
        tk = item["ticker"]
        old = existing_map.get(tk)
        if old and len(old.get("candles", [])) >= 60:
            need_inc.append(tk)
        else:
            need_full.append(tk)

    full_candles = download_candles_batch(need_full, period="5y") if need_full else {}
    inc_candles = download_candles_batch(need_inc, period="1mo") if need_inc else {}

    split_recheck = []
    merged_candles = {}
    for item in universe:
        tk = item["ticker"]
        if tk in full_candles:
            merged_candles[tk] = full_candles[tk]
            continue
        old_bars = (existing_map.get(tk) or {}).get("candles", [])
        new_bars = inc_candles.get(tk, [])
        if old_bars and new_bars:
            old_map = {b[0]: b for b in old_bars}
            overlap_ok = True
            for nb in new_bars:
                if nb[0] in old_map:
                    oc = old_map[nb[0]][4]
                    if oc > 0 and abs(nb[4] - oc) / oc > 0.025:
                        overlap_ok = False
                        break
            if not overlap_ok:
                split_recheck.append(tk)
            else:
                for nb in new_bars:
                    old_map[nb[0]] = nb
                merged_candles[tk] = [old_map[d] for d in sorted(old_map.keys())][-1300:]
        elif old_bars:
            merged_candles[tk] = old_bars

    if split_recheck:
        print(f"[INFO] 액면분할/수정주가 괴리 감지 {len(split_recheck)}종목 5년 재수집")
        re_bars = download_candles_batch(split_recheck, period="5y")
        merged_candles.update(re_bars)

    # 재무제표 주간 캐시 확인 (7일 주기로 분할 갱신)
    fin_cache = {}
    if os.path.exists(CACHE_META_PATH):
        try:
            with open(CACHE_META_PATH, "r", encoding="utf-8") as f:
                fin_cache = json.load(f)
        except Exception:
            fin_cache = {}

    now_ts = time.time()
    to_fetch_fund = []
    for item in universe:
        tk = item["ticker"]
        if not merged_candles.get(tk):
            continue
        old = existing_map.get(tk) or {}
        last_ts = fin_cache.get(tk, 0)
        has_fin = bool((old.get("financials") or {}).get("annual"))
        if not has_fin or (now_ts - last_ts) > 7 * 86400:
            to_fetch_fund.append(item)

    to_fetch_fund = to_fetch_fund[:220]  # 실행 시간 5분 이내 보장
    print(f"[INFO] 재무·컨센서스 갱신 대상: {len(to_fetch_fund)}종목")

    fund_results = {}
    if to_fetch_fund:
        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = {}
            for item in to_fetch_fund:
                bars = merged_candles.get(item["ticker"], [])
                p = bars[-1][4] if bars else 0
                futs[ex.submit(fetch_fundamentals_worker, item, p)] = item["ticker"]
            for fut in as_completed(futs):
                tk, res = fut.result()
                fund_results[tk] = res
                fin_cache[tk] = now_ts

    try:
        with open(CACHE_META_PATH, "w", encoding="utf-8") as f:
            json.dump(fin_cache, f)
    except Exception:
        pass

    final_stocks = []
    index_stocks = []

    for item in universe:
        tk = item["ticker"]
        bars = merged_candles.get(tk, [])
        if not bars:
            continue
        old = existing_map.get(tk) or {}
        f_new = fund_results.get(tk)

        cur_close = bars[-1][4]
        prev_close = bars[-2][4] if len(bars) >= 2 else cur_close
        chg_pct = ((cur_close - prev_close) / prev_close * 100.0) if prev_close > 0 else 0.0
        tv = cur_close * (bars[-1][5] or 0)

        closes = np.array([b[4] for b in bars], dtype=float)
        rsi = compute_rsi(closes, 14)

        ret_3y = None
        if len(bars) >= 720 and bars[-720][4] > 0:
            ret_3y = round(((cur_close - bars[-720][4]) / bars[-720][4]) * 100.0, 1)
        elif len(bars) >= 250 and bars[0][4] > 0:
            ret_3y = round(((cur_close - bars[0][4]) / bars[0][4]) * 100.0, 1)

        src = f_new if f_new else old
        rec = {
            "ticker": tk,
            "name": item["name"],
            "market": item["market"],
            "price": round(cur_close, 2),
            "changePct": round(chg_pct, 2),
            "tradingValue": round(tv, 0),
            "marketCap": src.get("marketCap") or old.get("marketCap") or 0,
            "per": src.get("per") if src.get("per") is not None else old.get("per"),
            "forwardPer": src.get("forwardPer") if src.get("forwardPer") is not None else old.get("forwardPer"),
            "pbr": src.get("pbr") if src.get("pbr") is not None else old.get("pbr"),
            "psr": src.get("psr") if src.get("psr") is not None else old.get("psr"),
            "roe": src.get("roe") if src.get("roe") is not None else old.get("roe"),
            "roic": src.get("roic") if src.get("roic") is not None else old.get("roic"),
            "opm": src.get("opm") if src.get("opm") is not None else old.get("opm"),
            "debtRatio": src.get("debtRatio") if src.get("debtRatio") is not None else old.get("debtRatio"),
            "dividendYield": src.get("dividendYield") if src.get("dividendYield") is not None else (old.get("dividendYield") or 0.0),
            "return3Y": ret_3y,
            "rsi": rsi,
            "analyst": src.get("analyst") or old.get("analyst"),
            "candles": bars,
            "financials": src.get("financials") if (src.get("financials") or {}).get("annual") else (old.get("financials") or {"annual": [], "quarterly": []}),
            "buybacks": old.get("buybacks") or [],
            "news": src.get("news") if src.get("news") else (old.get("news") or []),
        }
        final_stocks.append(rec)

        idx_rec = {k: v for k, v in rec.items() if k not in ("candles", "financials", "buybacks", "news")}
        index_stocks.append(idx_rec)

    db_payload = sanitize_for_json({
        "updated_at": today_str,
        "count": len(final_stocks),
        "macro": macro,
        "releases": releases,
        "stocks": final_stocks,
    })

    idx_payload = sanitize_for_json({
        "updated_at": today_str,
        "count": len(index_stocks),
        "macro": macro,
        "releases": releases,
        "stocks": index_stocks,
    })

    with gzip.open(DB_PATH, "wt", encoding="utf-8", compresslevel=6) as f:
        json.dump(db_payload, f, ensure_ascii=False, allow_nan=False)

    with gzip.open(INDEX_PATH, "wt", encoding="utf-8", compresslevel=6) as f:
        json.dump(idx_payload, f, ensure_ascii=False, allow_nan=False)

    try:
        df_xlsx = pd.DataFrame(index_stocks)
        df_xlsx.to_excel(XLSX_PATH, index=False)
    except Exception:
        pass

    elapsed = round(time.time() - t0, 1)
    print(f"[DONE] {len(final_stocks)}종목 저장 완료 ({elapsed}s)")

    if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
        try:
            msg = f"✅ Sutock DB 자동 동기화 완료\n- 기준일: {today_str}\n- 종목수: {len(final_stocks)}종목\n- 소요시간: {elapsed}초"
            requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                json={"chat_id": TELEGRAM_CHAT_ID, "text": msg},
                timeout=6,
            )
        except Exception:
            pass


if __name__ == "__main__":
    main()
