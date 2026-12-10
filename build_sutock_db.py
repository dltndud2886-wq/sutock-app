import os, json, gzip, time
from datetime import datetime, timedelta
import pandas as pd
import yfinance as yf
import FinanceDataReader as fdr
from tqdm import tqdm

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "sutock_db.json.gz")
XLSX_PATH = os.path.join(BASE_DIR, "sutock_summary.xlsx")

def get_universe():
    """한국(KOSPI/KOSDAQ) 및 미국(S&P500/NASDAQ 대표종목) 유니버스 확보"""
    universe = []
    try:
        krx = fdr.StockListing('KRX')
        krx = krx.sort_values(by='Marcap', ascending=False).head(400) # 상위 400개 (전종목 원할 시 .head() 제거)
        for _, r in krx.iterrows():
            suffix = ".KS" if r['Market'] == "KOSPI" else ".KQ"
            universe.append({
                "ticker": f"{r['Code']}{suffix}",
                "name": r['Name'],
                "market": "KR",
                "marcap": float(r.get('Marcap', 0))
            })
    except Exception as e:
        print("KRX 리스트 로드 오류:", e)

    try:
        sp500 = fdr.StockListing('S&P500').head(300) # 미국 S&P500 상위 300개 (전체 원할 시 .head() 제거)
        for _, r in sp500.iterrows():
            sym = str(r['Symbol']).replace('.', '-')
            universe.append({
                "ticker": sym,
                "name": r['Name'],
                "market": "US",
                "marcap": 0
            })
    except Exception as e:
        print("US 리스트 로드 오류:", e)
    return universe

def load_existing_db():
    if os.path.exists(DB_PATH):
        with gzip.open(DB_PATH, 'rt', encoding='utf-8') as f:
            return json.load(f)
    return {"updated_at": "", "stocks": {}}

def main():
    db = load_existing_db()
    stocks = db.get("stocks", {})
    universe = get_universe()
    today_str = datetime.now().strftime("%Y-%m-%d")
    five_years_ago = (datetime.now() - timedelta(days=365*5)).strftime("%Y-%m-%d")

    print(f"[{datetime.now().strftime('%H:%M:%S')}] 총 {len(universe)}개 종목 증분 동기화 시작...")
    summary_rows = []

    for item in tqdm(universe):
        tk = item["ticker"]
        existing = stocks.get(tk)
        
        # 마지막 저장 날짜 확인 (없으면 5년 전부터, 있으면 마지막 날짜 다음날부터 누락분만 수신)
        if existing and len(existing.get("candles", [])) > 0:
            last_date = existing["candles"][-1][0]
            if last_date >= today_str:
                continue
            start_date = (datetime.strptime(last_date, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
        else:
            start_date = five_years_ago

        try:
            df = yf.download(tk, start=start_date, progress=False, auto_adjust=True)
            if df is None or df.empty:
                continue
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = df.columns.get_level_values(0)

            new_candles = []
            for idx, row in df.iterrows():
                d_str = idx.strftime("%Y-%m-%d")
                if existing and any(c[0] == d_str for c in existing["candles"]):
                    continue
                new_candles.append([
                    d_str,
                    round(float(row['Open']), 2),
                    round(float(row['High']), 2),
                    round(float(row['Low']), 2),
                    round(float(row['Close']), 2),
                    int(row['Volume'])
                ])

            if not existing:
                # 신규 종목일 때만 기본 재무지표 1회 조회
                info = {}
                try:
                    t_obj = yf.Ticker(tk)
                    fi = t_obj.fast_info
                    inf = t_obj.info
                    info = {
                        "per": round(inf.get("trailingPE") or 0, 2),
                        "pbr": round(inf.get("priceToBook") or 0, 2),
                        "psr": round(inf.get("priceToSalesTrailing12Months") or 0, 2),
                        "roe": round((inf.get("returnOnEquity") or 0) * 100, 2),
                        "marcap": inf.get("marketCap") or item["marcap"]
                    }
                except:
                    info = {"per": 0, "pbr": 0, "psr": 0, "roe": 0, "marcap": item["marcap"]}

                stocks[tk] = {
                    "name": item["name"],
                    "market": item["market"],
                    "fundamentals": info,
                    "candles": new_candles
                }
            else:
                existing["candles"].extend(new_candles)
                # 최근 5년(약 1,260거래일)만 유지
                existing["candles"] = existing["candles"][-1300:]

            last_c = stocks[tk]["candles"][-1]
            f_data = stocks[tk]["fundamentals"]
            summary_rows.append({
                "티커": tk, "종목명": item["name"], "시장": item["market"],
                "기준일": last_c[0], "종가": last_c[4], "거래량": last_c[5],
                "PER": f_data["per"], "PBR": f_data["pbr"], "ROE(%)": f_data["roe"],
                "누적일봉수": len(stocks[tk]["candles"])
            })
        except Exception:
            continue

    db["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    db["stocks"] = stocks

    # 1. Sutock 앱 초고속 로딩용 압축 DB 저장
    with gzip.open(DB_PATH, 'wt', encoding='utf-8') as f:
        json.dump(db, f, separators=(',', ':'), ensure_ascii=False)

    # 2. 엑셀 확인용 요약 파일 저장
    if summary_rows:
        pd.DataFrame(summary_rows).to_excel(XLSX_PATH, index=False)

    print(f"완료! 총 {len(stocks)}개 종목 누적 저장됨 -> {DB_PATH}")

if __name__ == "__main__":
    main()
