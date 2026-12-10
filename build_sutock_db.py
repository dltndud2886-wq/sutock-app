import os
import json
import gzip
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from urllib.request import urlopen, Request
from urllib.parse import quote
import pandas as pd
import yfinance as yf
import FinanceDataReader as fdr
from tqdm import tqdm

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "sutock_db.json.gz")
EXCEL_PATH = os.path.join(BASE_DIR, "sutock_summary.xlsx")

MACRO_SYMBOLS = {
    "SPX": ("^GSPC", "S&P 500", False),
    "NDX": ("^IXIC", "NASDAQ", False),
    "KOSPI": ("^KS11", "KOSPI", False),
    "KOSDAQ": ("^KQ11", "KOSDAQ", False),
    "US10Y": ("^TNX", "미 10년물", True),
    "BTC": ("BTC-USD", "비트코인", False),
    "USDKRW": ("KRW=X", "원/달러", False),
    "VIX": ("^VIX", "VIX 공포", False)
}

def fetch_live_macro_indices():
    """Yahoo Finance에서 8대 글로벌 핵심 지수/금리/환율 최신 종가 및 등락률을 자동 수집합니다."""
    results = {}
    for key, (sym, label, is_yield) in MACRO_SYMBOLS.items():
        try:
            hist = yf.Ticker(sym).history(period="5d", interval="1d")
            if hist is not None and len(hist) >= 1:
                close_val = float(hist["Close"].iloc[-1])
                prev_val = float(hist["Close"].iloc[-2]) if len(hist) >= 2 else close_val
                pct = ((close_val - prev_val) / prev_val * 100.0) if prev_val > 0 else 0.0
                if key == "USDKRW":
                    val_str = f"{close_val:,.1f}원"
                elif key == "BTC":
                    val_str = f"${round(close_val):,}"
                elif is_yield:
                    val_str = f"{close_val:.2f}%"
                else:
                    val_str = f"{close_val:,.2f}"
                results[key] = {
                    "id": key,
                    "label": label,
                    "value": val_str,
                    "change": f"{pct:+.2f}%",
                    "up": bool(pct >= 0)
                }
        except Exception:
            continue
    return results

def fetch_live_macro_releases():
    """구글 뉴스 한국어 경제 RSS에서 실제 FOMC·한국은행 기준금리·미국 고용지표 최신 발표 내역을 자동 수집합니다."""
    queries = [
        ("미국 연준 (FOMC) 기준금리 결정", "연준 FOMC 기준금리 결정 점도표"),
        ("한국은행 (금통위) 기준금리 결정", "한국은행 금통위 기준금리 결정"),
        ("미국 고용지표 (NFP) · 물가(CPI) 발표", "미국 비농업 고용지수 실업률 CPI 발표")
    ]
    releases = []
    for category, q in queries:
        try:
            url = f"https://news.google.com/rss/search?q={quote(q)}&hl=ko&gl=KR&ceid=KR:ko"
            req = Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urlopen(req, timeout=8) as resp:
                xml_data = resp.read()
            root = ET.fromstring(xml_data)
            items = root.findall(".//item")[:2]
            for it in items:
                title = (it.findtext("title") or "").strip()
                pub_date = (it.findtext("pubDate") or "")[:16].strip()
                link = (it.findtext("link") or "").strip()
                if title:
                    releases.append({
                        "date": f"{pub_date} · {category}",
                        "title": title,
                        "actual": "실시간 공식 발표 헤드라인",
                        "impact": "GitHub Actions가 매일 최신 중앙은행·거시경제 발표 보도를 자동 수집하여 반영합니다.",
                        "url": link
                    })
                    break
        except Exception:
            continue
    return releases

def get_target_tickers():
    """KOSPI 시총 상위 200 + KOSDAQ 시총 상위 100 + S&P500 주요 350종목을 수집 대상으로 구성합니다."""
    tickers = []
    try:
        krx = fdr.StockListing("KRX")
        krx = krx.sort_values(by="Marcap", ascending=False)
        kospi = krx[krx["Market"] == "KOSPI"].head(200)
        kosdaq = krx[krx["Market"] == "KOSDAQ"].head(100)
        for _, row in kospi.iterrows():
            tickers.append((f"{row['Code']}.KS", str(row["Name"]), "KR", float(row.get("Marcap", 0) or 0)))
        for _, row in kosdaq.iterrows():
            tickers.append((f"{row['Code']}.KQ", str(row["Name"]), "KR", float(row.get("Marcap", 0) or 0)))
    except Exception as e:
        print("KRX 목록 조회 경고:", e)

    try:
        sp500 = fdr.StockListing("S&P500").head(350)
        for _, row in sp500.iterrows():
            sym = str(row["Symbol"]).replace(".", "-")
            tickers.append((sym, str(row["Name"]), "US", 0.0))
    except Exception as e:
        print("S&P500 목록 조회 경고:", e)

    return tickers

def load_existing_db():
    if not os.path.exists(DB_PATH):
        return {"updated_at": "", "macro": {}, "releases": [], "stocks": {}}
    try:
        with gzip.open(DB_PATH, "rt", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"updated_at": "", "macro": {}, "releases": [], "stocks": {}}

def main():
    db = load_existing_db()
    stocks = db.get("stocks", {})

    print("1/3 글로벌 지수 및 FOMC·중앙은행 최신 발표치 자동 수집 중...")
    macro_data = fetch_live_macro_indices()
    releases_data = fetch_live_macro_releases()
    if macro_data:
        db["macro"] = macro_data
    if releases_data:
        db["releases"] = releases_data

    print("2/3 한·미 주요 종목 5년 일봉 & Forward PER 증분 수집 중...")
    targets = get_target_tickers()
    five_years_ago = (datetime.now() - timedelta(days=365 * 5 + 15)).strftime("%Y-%m-%d")

    for tk, name, market, marcap_krx in tqdm(targets, desc="Sutock Sync"):
        try:
            existing = stocks.get(tk, {})
            old_candles = existing.get("candles", [])
            start_dt = old_candles[-5][0] if len(old_candles) >= 5 else five_years_ago

            t_obj = yf.Ticker(tk)
            hist = t_obj.history(start=start_dt, interval="1d", auto_adjust=True)
            if hist is None or hist.empty:
                continue

            candle_map = {c[0]: c for c in old_candles}
            for dt_idx, row in hist.iterrows():
                d_str = dt_idx.strftime("%Y-%m-%d")
                c_val = float(row["Close"])
                if pd.isna(c_val) or c_val <= 0:
                    continue
                candle_map[d_str] = [
                    d_str,
                    round(float(row["Open"]) if not pd.isna(row["Open"]) else c_val, 2),
                    round(float(row["High"]) if not pd.isna(row["High"]) else c_val, 2),
                    round(float(row["Low"]) if not pd.isna(row["Low"]) else c_val, 2),
                    round(c_val, 2),
                    int(row["Volume"]) if not pd.isna(row["Volume"]) else 0
                ]

            merged_candles = sorted(candle_map.values(), key=lambda x: x[0])[-1300:]

            # Refresh fundamentals & Forward P/E
            fund = existing.get("fundamentals", {})
            try:
                info = t_obj.info or {}
                per = info.get("trailingPE") or fund.get("per") or 0
                fpe = info.get("forwardPE") or fund.get("forwardPe") or 0
                pbr = info.get("priceToBook") or fund.get("pbr") or 0
                psr = info.get("priceToSalesTrailing12Months") or fund.get("psr") or 0
                roe_raw = info.get("returnOnEquity")
                roe = round(float(roe_raw) * 100, 1) if roe_raw is not None and not pd.isna(roe_raw) else (fund.get("roe") or 0)
                mcap = info.get("marketCap") or marcap_krx or fund.get("marcap") or 0
                fund = {
                    "per": round(float(per), 1) if per and not pd.isna(per) else 0,
                    "forwardPe": round(float(fpe), 1) if fpe and not pd.isna(fpe) else 0,
                    "pbr": round(float(pbr), 2) if pbr and not pd.isna(pbr) else 0,
                    "psr": round(float(psr), 1) if psr and not pd.isna(psr) else 0,
                    "roe": float(roe),
                    "marcap": float(mcap)
                }
            except Exception:
                if marcap_krx and not fund.get("marcap"):
                    fund["marcap"] = marcap_krx

            stocks[tk] = {
                "name": name,
                "market": market,
                "candles": merged_candles,
                "fundamentals": fund
            }
        except Exception:
            continue

    db["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M")
    db["stocks"] = stocks

    print(f"3/3 압축 DB 저장 ({len(stocks)}종목)...")
    with gzip.open(DB_PATH, "wt", encoding="utf-8") as f:
        json.dump(db, f, ensure_ascii=False, allow_nan=False)

    # Summary Excel
    summary_rows = []
    for tk, item in stocks.items():
        cs = item.get("candles", [])
        if not cs:
            continue
        f = item.get("fundamentals", {})
        summary_rows.append({
            "티커": tk, "종목명": item.get("name", tk), "시장": item.get("market", ""),
            "기준일": cs[-1][0], "종가": cs[-1][4], "거래량": cs[-1][5],
            "PER": f.get("per", 0), "Forward_PER": f.get("forwardPe", 0),
            "PBR": f.get("pbr", 0), "ROE": f.get("roe", 0), "시가총액": f.get("marcap", 0)
        })
    if summary_rows:
        pd.DataFrame(summary_rows).to_excel(EXCEL_PATH, index=False)

if __name__ == "__main__":
    main()
