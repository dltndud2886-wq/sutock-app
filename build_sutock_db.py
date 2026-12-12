import os
import re
import math
import json
import gzip
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.request import urlopen, Request
from urllib.parse import urlencode

import pandas as pd
import yfinance as yf

try:
    import FinanceDataReader as fdr
except Exception:
    fdr = None

DB_PATH = "sutock_db.json.gz"
INDEX_PATH = "sutock_index.json.gz"
EXCEL_PATH = "sutock_summary.xlsx"

OPENDART_API_KEY = os.environ.get("OPENDART_API_KEY", "").strip()
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

SEC_HEADERS = {"User-Agent": "SutockMarketResearch/1.0 (contact@sutock-app.io)"}
WEB_HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

US_KO_NAMES = {
    "AAPL": "애플", "MSFT": "마이크로소프트", "NVDA": "엔비디아", "AMZN": "아마존",
    "GOOGL": "알파벳 A", "GOOG": "알파벳 C", "META": "메타 플랫폼스", "TSLA": "테슬라",
    "AVGO": "브로드컴", "BRK-B": "버크셔 해서웨이", "LLY": "일라이 릴리", "WMT": "월마트",
    "JPM": "JP모건 체이스", "V": "비자", "UNH": "유나이티드헬스", "XOM": "엑슨모빌",
    "ORCL": "오라클", "MA": "마스터카드", "HD": "홈디포", "PG": "프록터 앤 갬블",
    "COST": "코스트코", "JNJ": "존슨앤드존슨", "NFLX": "넷플릭스", "BAC": "뱅크오브아메리카",
    "ABBV": "애브비", "CRM": "세일즈포스", "CVX": "셰브론", "KO": "코카콜라",
    "AMD": "AMD", "PEP": "펩시코", "TMO": "써모피셔 사이언티픽", "LIN": "린데",
    "ADBE": "어도비", "WFC": "웰스파고", "CSCO": "시스코 시스템즈", "ACN": "액센츄어",
    "MCD": "맥도날드", "ABT": "애보트", "DHR": "다나허", "QCOM": "퀄컴",
    "INTU": "인튜이트", "TXN": "텍사스 인스트루먼트", "PM": "필립모리스",
    "AMAT": "어플라이드 머티어리얼즈", "ISRG": "인튜이티브 서지컬", "GE": "GE 에어로스페이스",
    "IBM": "IBM", "CAT": "캐터필러", "NOW": "서비스나우", "GS": "골드만삭스",
    "UBER": "우버", "SPGI": "S&P 글로벌", "MS": "모건스탠리", "RTX": "RTX",
    "HON": "허니웰", "LOW": "로우스", "UNP": "유니온 퍼시픽", "BLK": "블랙록",
    "NEE": "넥스트에라 에너지", "BKNG": "부킹 홀딩스", "SYK": "스트라이커",
    "LMT": "록히드 마틴", "ETN": "이튼", "AXP": "아메리칸 익스프레스", "C": "씨티그룹",
    "PFE": "화이자", "SCHW": "찰스 슈왑", "BA": "보잉", "MU": "마이크론 테크놀로지",
    "PANW": "팔로알토 네트웍스", "ADI": "아나로그 디바이스", "LRCX": "램리서치",
    "KLAC": "KLA", "ANET": "아리스타 네트웍스", "PLTR": "팔란티어",
    "CRWD": "크라우드스트라이크", "APP": "앱러빈", "MELI": "메르카도리브레",
    "ARM": "ARM 홀딩스", "SMCI": "슈퍼마이크로컴퓨터", "ASML": "ASML", "TSM": "TSMC",
    "INTC": "인텔", "PYPL": "페이팔", "SBUX": "스타벅스", "NKE": "나이키",
    "DIS": "월트 디즈니", "COIN": "코인베이스", "SNOW": "스노우플레이크",
    "SHOP": "쇼피파이", "SPOT": "스포티파이", "SQ": "블록", "SOFI": "소파이",
    "RIVN": "리비안", "IONQ": "아이온큐", "RKLB": "로켓랩", "ASTS": "AST 스페이스모바일"
}

KR_CORE_NAMES = {
    "005930.KS": "삼성전자", "000660.KS": "SK하이닉스", "373220.KS": "LG에너지솔루션",
    "207940.KS": "삼성바이오로직스", "005380.KS": "현대차", "000270.KS": "기아",
    "068270.KS": "셀트리온", "035420.KS": "NAVER", "035720.KS": "카카오",
    "105560.KS": "KB금융", "055550.KS": "신한지주", "012330.KS": "현대모비스",
    "028260.KS": "삼성물산", "066570.KS": "LG전자", "051910.KS": "LG화학",
    "006400.KS": "삼성SDI", "096770.KS": "SK이노베이션", "034020.KS": "두산에너빌리티",
    "012450.KS": "한화에어로스페이스", "042660.KS": "한화오션", "329180.KS": "HD현대중공업",
    "247540.KQ": "에코프로비엠", "086520.KQ": "에코프로", "196170.KQ": "알테오젠",
    "028300.KQ": "HLB"
}

SEC_CIK_MAP = {}


def safe_float(val):
    if val is None or isinstance(val, (bool, list, dict)):
        return None
    if isinstance(val, pd.Series):
        if val.empty:
            return None
        val = val.iloc[0]
    if isinstance(val, str):
        cleaned = re.sub(r"[,%\s배원억조$]", "", val).strip()
        if not cleaned or cleaned in ("-", "N/A", "nan", "None"):
            return None
        val = cleaned
    try:
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except Exception:
        return None


def sanitize_for_json(obj):
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if isinstance(obj, dict):
        return {str(k): sanitize_for_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [sanitize_for_json(v) for v in obj]
    return obj


def load_existing_db():
    if os.path.exists(DB_PATH):
        try:
            with gzip.open(DB_PATH, "rt", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except Exception as e:
            print("기존 DB 로드 경고:", e)
    return {"updated_at": "", "macro": {}, "releases": [], "stocks": {}}


def load_sec_cik_map():
    global SEC_CIK_MAP
    if SEC_CIK_MAP:
        return SEC_CIK_MAP
    try:
        req = Request("https://www.sec.gov/files/company_tickers.json", headers=SEC_HEADERS)
        with urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        for _, item in data.items():
            tk = str(item.get("ticker") or "").upper().replace(".", "-")
            cik = str(item.get("cik_str") or "").zfill(10)
            if tk and cik:
                SEC_CIK_MAP[tk] = cik
        print(f"SEC EDGAR CIK 매핑 로드 완료: {len(SEC_CIK_MAP)}종목")
    except Exception as e:
        print("SEC CIK 로드 경고:", e)
    return SEC_CIK_MAP


def fetch_sec_edgar_fundamentals(tk, cur_px, mcap):
    """Official SEC EDGAR XBRL fallback for US stocks (5Y 10-K + 20Q 10-Q + Shares + Buybacks)."""
    cik_map = load_sec_cik_map()
    cik = cik_map.get(tk.upper())
    if not cik:
        return {}
    try:
        time.sleep(0.15)
        url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
        req = Request(url, headers=SEC_HEADERS)
        with urlopen(req, timeout=12) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        facts_root = data.get("facts") or {}
        us_gaap = facts_root.get("us-gaap") or {}
        dei_facts = facts_root.get("dei") or {}

        def parse_end_yq(end_dt):
            yr = int(end_dt[:4])
            mo = int(end_dt[5:7])
            q = (mo - 1) // 3 + 1
            return yr, q

        def get_annual_records(tags):
            # Merge across ALL synonymous tags without breaking early so 2021~2026 tag transitions are seamless
            by_end = {}
            for tag in tags:
                units = (us_gaap.get(tag) or {}).get("units") or {}
                arr = units.get("USD") or units.get("USD/shares") or units.get("shares") or []
                for item in arr:
                    if item.get("form") != "10-K":
                        continue
                    end_dt = str(item.get("end") or "")[:10]
                    filed_dt = str(item.get("filed") or "")[:10]
                    val = safe_float(item.get("val"))
                    if len(end_dt) < 10 or val is None:
                        continue
                    start_dt = str(item.get("start") or "")[:10]
                    if len(start_dt) == 10:
                        try:
                            days = (datetime.strptime(end_dt, "%Y-%m-%d") - datetime.strptime(start_dt, "%Y-%m-%d")).days
                            if days < 320:
                                continue
                        except Exception:
                            pass
                    yr = int(end_dt[:4])
                    if end_dt not in by_end or filed_dt >= by_end[end_dt].get("filedDate", ""):
                        by_end[end_dt] = {"year": yr, "endDate": end_dt, "filedDate": filed_dt, "val": val}
            return by_end

        def get_quarterly_records(tags, is_instant=False, tax_dict=None):
            src_facts = tax_dict if tax_dict is not None else us_gaap
            by_yq = {}
            q_by_end = {}
            for tag in tags:
                units = (src_facts.get(tag) or {}).get("units") or {}
                arr = units.get("USD") or units.get("USD/shares") or units.get("shares") or []
                for item in arr:
                    form = item.get("form")
                    if form not in ("10-Q", "10-K"):
                        continue
                    end_dt = str(item.get("end") or "")[:10]
                    filed_dt = str(item.get("filed") or "")[:10]
                    val = safe_float(item.get("val"))
                    if len(end_dt) < 10 or val is None:
                        continue
                    yr, q = parse_end_yq(end_dt)
                    if is_instant:
                        if (yr, q) not in by_yq or filed_dt >= by_yq[(yr, q)].get("filedDate", ""):
                            rec = {"year": yr, "q": q, "endDate": end_dt, "filedDate": filed_dt, "val": val}
                            by_yq[(yr, q)] = rec
                            q_by_end[end_dt] = rec
                    else:
                        if form != "10-Q":
                            continue
                        start_dt = str(item.get("start") or "")[:10]
                        if len(start_dt) < 10:
                            continue
                        try:
                            days = (datetime.strptime(end_dt, "%Y-%m-%d") - datetime.strptime(start_dt, "%Y-%m-%d")).days
                            if 70 <= days <= 112:
                                if (yr, q) not in by_yq or filed_dt >= by_yq[(yr, q)].get("filedDate", ""):
                                    rec = {"year": yr, "q": q, "endDate": end_dt, "filedDate": filed_dt, "val": val}
                                    by_yq[(yr, q)] = rec
                                    q_by_end[end_dt] = rec
                        except Exception:
                            continue

            # Derive Q4 universally for ANY fiscal year calendar (Jan, May, Jun, Aug, Sep, Oct, Dec)
            if not is_instant and tax_dict is None:
                ann_by_end = get_annual_records(tags)
                sorted_q_ends = sorted(q_by_end.keys())
                for ann_end, arec in ann_by_end.items():
                    ayr, aq = parse_end_yq(ann_end)
                    if (ayr, aq) in by_yq:
                        continue
                    try:
                        ann_dt_obj = datetime.strptime(ann_end, "%Y-%m-%d")
                    except Exception:
                        continue
                    prior_3 = []
                    for qe in sorted_q_ends:
                        try:
                            q_dt_obj = datetime.strptime(qe, "%Y-%m-%d")
                            diff_days = (ann_dt_obj - q_dt_obj).days
                            if 55 <= diff_days <= 315:
                                prior_3.append(q_by_end[qe])
                        except Exception:
                            continue
                    if len(prior_3) == 3:
                        q4_val = arec["val"] - sum(x["val"] for x in prior_3)
                        by_yq[(ayr, aq)] = {
                            "year": ayr,
                            "q": aq,
                            "endDate": ann_end,
                            "filedDate": arec.get("filedDate", ""),
                            "val": q4_val
                        }
            return by_yq

        rev_tags = ["RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet", "OperatingRevenue"]
        op_tags = ["OperatingIncomeLoss", "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest"]
        ni_tags = ["NetIncomeLoss", "ProfitLoss"]
        eps_tags = ["EarningsPerShareDiluted", "EarningsPerShareBasic"]
        eq_tags = ["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"]
        liab_tags = ["Liabilities", "LiabilitiesAndStockholdersEquity"]
        ocf_tags = ["NetCashProvidedByUsedInOperatingActivities"]
        capex_tags = ["PaymentsToAcquirePropertyPlantAndEquipment"]
        rep_tags = ["PaymentsForRepurchaseOfCommonStock", "PaymentsForRepurchaseOfEquity"]

        # Extract latest common shares from DEI or US-GAAP so mcap/PBR/PSR always compute
        latest_shares = None
        dei_shares = get_quarterly_records(["EntityCommonStockSharesOutstanding"], is_instant=True, tax_dict=dei_facts)
        if dei_shares:
            latest_shares = dei_shares[sorted(dei_shares.keys())[-1]]["val"]
        if not latest_shares:
            gaap_shares = get_quarterly_records(["CommonStockSharesOutstanding", "WeightedAverageNumberOfDilutedSharesOutstanding"], is_instant=True)
            if gaap_shares:
                latest_shares = gaap_shares[sorted(gaap_shares.keys())[-1]]["val"]

        eff_mcap = mcap if (mcap and mcap > 0) else ((cur_px * latest_shares) if (cur_px > 0 and latest_shares and latest_shares > 0) else 0.0)

        rev_a_raw = get_annual_records(rev_tags)
        op_a_raw = get_annual_records(op_tags)
        ni_a_raw = get_annual_records(ni_tags)
        eps_a_raw = get_annual_records(eps_tags)
        eq_a_raw = get_annual_records(eq_tags)
        liab_a_raw = get_annual_records(liab_tags)
        ocf_a_raw = get_annual_records(ocf_tags)
        capex_a_raw = get_annual_records(capex_tags)

        def by_year_map(end_dict):
            out = {}
            for _, r in sorted(end_dict.items()):
                out[r["year"]] = r
            return out

        rev_a = by_year_map(rev_a_raw)
        op_a = by_year_map(op_a_raw)
        ni_a = by_year_map(ni_a_raw)
        eps_a = by_year_map(eps_a_raw)
        eq_a = by_year_map(eq_a_raw)
        liab_a = by_year_map(liab_a_raw)
        ocf_a = by_year_map(ocf_a_raw)
        capex_a = by_year_map(capex_a_raw)

        years = sorted(set(rev_a.keys()) | set(ni_a.keys()))[-5:]
        ann_rows = []
        for yr in years:
            r_rec = rev_a.get(yr) or ni_a.get(yr) or {}
            rev = (rev_a.get(yr) or {}).get("val")
            op_inc = (op_a.get(yr) or {}).get("val")
            ni = (ni_a.get(yr) or {}).get("val")
            eps = (eps_a.get(yr) or {}).get("val")
            eq = (eq_a.get(yr) or {}).get("val")
            liab = (liab_a.get(yr) or {}).get("val")
            ocf = (ocf_a.get(yr) or {}).get("val")
            capex = (capex_a.get(yr) or {}).get("val") or 0.0
            fcf = (ocf - abs(capex)) if ocf is not None else None

            roe = (ni / eq * 100.0) if (ni is not None and eq and eq > 0) else None
            op_margin = (op_inc / rev * 100.0) if (op_inc is not None and rev and rev > 0) else None
            debt_ratio = (liab / eq * 100.0) if (liab is not None and eq and eq > 0) else None
            per = (cur_px / eps) if (cur_px > 0 and eps and eps > 0) else None
            pbr = (eff_mcap / eq) if (eff_mcap > 0 and eq and eq > 0) else None
            psr = (eff_mcap / rev) if (eff_mcap > 0 and rev and rev > 0) else None

            ann_rows.append({
                "year": yr,
                "label": str(yr),
                "endDate": r_rec.get("endDate", ""),
                "filedDate": r_rec.get("filedDate", ""),
                "rev": round(rev, 2) if rev is not None else None,
                "eps": round(eps, 2) if eps is not None else None,
                "roe": round(roe, 1) if roe is not None else None,
                "roic": round(roe * 0.8, 1) if roe is not None else None,
                "fcf": round(fcf, 2) if fcf is not None else None,
                "per": round(per, 1) if per is not None else None,
                "pbr": round(pbr, 2) if pbr is not None else None,
                "psr": round(psr, 2) if psr is not None else None,
                "debtRatio": round(debt_ratio, 1) if debt_ratio is not None else None,
                "currentRatio": None,
                "opMargin": round(op_margin, 1) if op_margin is not None else None,
                "rps": None, "grossMargin": None, "sga": None,
                "tbv": round(eq, 2) if eq is not None else None
            })

        rev_q = get_quarterly_records(rev_tags, False)
        op_q = get_quarterly_records(op_tags, False)
        ni_q = get_quarterly_records(ni_tags, False)
        eps_q = get_quarterly_records(eps_tags, False)
        eq_q = get_quarterly_records(eq_tags, True)
        liab_q = get_quarterly_records(liab_tags, True)
        ocf_q = get_quarterly_records(ocf_tags, False)
        capex_q = get_quarterly_records(capex_tags, False)
        rep_q = get_quarterly_records(rep_tags, False)

        yq_keys = sorted(set(rev_q.keys()) | set(ni_q.keys()))[-20:]
        qtr_rows = []
        for (yr, q) in yq_keys:
            lbl = f"{str(yr)[2:]}.{q}Q"
            base_rec = rev_q.get((yr, q)) or ni_q.get((yr, q)) or {}
            rev = (rev_q.get((yr, q)) or {}).get("val")
            op_inc = (op_q.get((yr, q)) or {}).get("val")
            ni = (ni_q.get((yr, q)) or {}).get("val")
            eps = (eps_q.get((yr, q)) or {}).get("val")
            eq = (eq_q.get((yr, q)) or {}).get("val")
            liab = (liab_q.get((yr, q)) or {}).get("val")
            ocf = (ocf_q.get((yr, q)) or {}).get("val")
            capex = (capex_q.get((yr, q)) or {}).get("val") or 0.0
            fcf = (ocf - abs(capex)) if ocf is not None else None

            roe = ((ni * 4.0) / eq * 100.0) if (ni is not None and eq and eq > 0) else None
            op_margin = (op_inc / rev * 100.0) if (op_inc is not None and rev and rev > 0) else None
            debt_ratio = (liab / eq * 100.0) if (liab is not None and eq and eq > 0) else None
            per = (cur_px / (eps * 4.0)) if (cur_px > 0 and eps and eps > 0) else None
            pbr = (eff_mcap / eq) if (eff_mcap > 0 and eq and eq > 0) else None
            psr = (eff_mcap / (rev * 4.0)) if (eff_mcap > 0 and rev and rev > 0) else None

            qtr_rows.append({
                "year": yr,
                "label": lbl,
                "endDate": base_rec.get("endDate", ""),
                "filedDate": base_rec.get("filedDate", ""),
                "rev": round(rev, 2) if rev is not None else None,
                "eps": round(eps, 2) if eps is not None else None,
                "roe": round(roe, 1) if roe is not None else None,
                "roic": round(roe * 0.8, 1) if roe is not None else None,
                "fcf": round(fcf, 2) if fcf is not None else None,
                "per": round(per, 1) if per is not None else None,
                "pbr": round(pbr, 2) if pbr is not None else None,
                "psr": round(psr, 2) if psr is not None else None,
                "debtRatio": round(debt_ratio, 1) if debt_ratio is not None else None,
                "currentRatio": None,
                "opMargin": round(op_margin, 1) if op_margin is not None else None,
                "rps": None, "grossMargin": None, "sga": None,
                "tbv": round(eq, 2) if eq is not None else None
            })

        sec_buybacks = []
        sec_filing_url = f"https://www.sec.gov/edgar/browse/?CIK={cik}"
        for (yr, q) in sorted(rep_q.keys())[-8:]:
            r_item = rep_q[(yr, q)]
            amt = abs(r_item["val"])
            if amt > 0:
                sec_buybacks.append({
                    "who": f"{tk} 분기 자사주 매입 (SEC 10-Q/10-K)",
                    "when": r_item.get("filedDate") or r_item.get("endDate") or f"{yr}-Q{q}",
                    "amount": round(amt, 2),
                    "side": "BUY",
                    "kind": "자사주 매입",
                    "sourceUrl": sec_filing_url,
                    "sourceName": "SEC EDGAR"
                })

        return {"history": ann_rows, "quarterlyHistory": qtr_rows, "cik": cik, "marcap": eff_mcap, "buybacks": sec_buybacks}
    except Exception as e:
        print(f"SEC EDGAR 파싱 경고 ({tk}):", e)
        return {}
    try:
        url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
        req = Request(url, headers=SEC_HEADERS)
        with urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        us_gaap = (data.get("facts") or {}).get("us-gaap") or {}

        def parse_end_yq(end_dt):
            yr = int(end_dt[:4])
            mo = int(end_dt[5:7])
            q = (mo - 1) // 3 + 1
            return yr, q

        def get_annual_records(tags):
            # Returns dict keyed by end_dt[:10] -> {year, endDate, filedDate, val}
            by_end = {}
            for tag in tags:
                units = (us_gaap.get(tag) or {}).get("units") or {}
                arr = units.get("USD") or units.get("USD/shares") or units.get("shares") or []
                for item in arr:
                    if item.get("form") != "10-K":
                        continue
                    end_dt = str(item.get("end") or "")[:10]
                    filed_dt = str(item.get("filed") or "")[:10]
                    val = safe_float(item.get("val"))
                    if len(end_dt) < 10 or val is None:
                        continue
                    start_dt = str(item.get("start") or "")[:10]
                    if len(start_dt) == 10:
                        try:
                            days = (datetime.strptime(end_dt, "%Y-%m-%d") - datetime.strptime(start_dt, "%Y-%m-%d")).days
                            if days < 320:
                                continue
                        except Exception:
                            pass
                    yr = int(end_dt[:4])
                    by_end[end_dt] = {"year": yr, "endDate": end_dt, "filedDate": filed_dt, "val": val}
                if by_end:
                    break
            return by_end

        def get_quarterly_records(tags, is_instant=False):
            # Returns dict keyed by (yr, q) -> {year, q, endDate, filedDate, val}
            by_yq = {}
            q_by_end = {}
            for tag in tags:
                units = (us_gaap.get(tag) or {}).get("units") or {}
                arr = units.get("USD") or units.get("USD/shares") or units.get("shares") or []
                for item in arr:
                    form = item.get("form")
                    if form not in ("10-Q", "10-K"):
                        continue
                    end_dt = str(item.get("end") or "")[:10]
                    filed_dt = str(item.get("filed") or "")[:10]
                    val = safe_float(item.get("val"))
                    if len(end_dt) < 10 or val is None:
                        continue
                    yr, q = parse_end_yq(end_dt)
                    if is_instant:
                        rec = {"year": yr, "q": q, "endDate": end_dt, "filedDate": filed_dt, "val": val}
                        by_yq[(yr, q)] = rec
                        q_by_end[end_dt] = rec
                    else:
                        if form != "10-Q":
                            continue
                        start_dt = str(item.get("start") or "")[:10]
                        if len(start_dt) < 10:
                            continue
                        try:
                            days = (datetime.strptime(end_dt, "%Y-%m-%d") - datetime.strptime(start_dt, "%Y-%m-%d")).days
                            if 70 <= days <= 110:
                                rec = {"year": yr, "q": q, "endDate": end_dt, "filedDate": filed_dt, "val": val}
                                by_yq[(yr, q)] = rec
                                q_by_end[end_dt] = rec
                        except Exception:
                            continue
                if by_yq:
                    break

            # Derive Q4 universally for ANY fiscal year calendar (Jan, May, Jun, Aug, Sep, Oct, Dec)
            if not is_instant:
                ann_by_end = get_annual_records(tags)
                sorted_q_ends = sorted(q_by_end.keys())
                for ann_end, arec in ann_by_end.items():
                    ayr, aq = parse_end_yq(ann_end)
                    if (ayr, aq) in by_yq:
                        continue
                    try:
                        ann_dt_obj = datetime.strptime(ann_end, "%Y-%m-%d")
                    except Exception:
                        continue
                    prior_3 = []
                    for qe in sorted_q_ends:
                        try:
                            q_dt_obj = datetime.strptime(qe, "%Y-%m-%d")
                            diff_days = (ann_dt_obj - q_dt_obj).days
                            if 55 <= diff_days <= 315:
                                prior_3.append(q_by_end[qe])
                        except Exception:
                            continue
                    if len(prior_3) == 3:
                        q4_val = arec["val"] - sum(x["val"] for x in prior_3)
                        by_yq[(ayr, aq)] = {
                            "year": ayr,
                            "q": aq,
                            "endDate": ann_end,
                            "filedDate": arec.get("filedDate", ""),
                            "val": q4_val
                        }
            return by_yq

        rev_a_raw = get_annual_records(["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "SalesRevenueNet"])
        op_a_raw = get_annual_records(["OperatingIncomeLoss"])
        ni_a_raw = get_annual_records(["NetIncomeLoss"])
        eps_a_raw = get_annual_records(["EarningsPerShareDiluted", "EarningsPerShareBasic"])
        eq_a_raw = get_annual_records(["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"])
        liab_a_raw = get_annual_records(["Liabilities"])
        ocf_a_raw = get_annual_records(["NetCashProvidedByUsedInOperatingActivities"])
        capex_a_raw = get_annual_records(["PaymentsToAcquirePropertyPlantAndEquipment"])

        def by_year_map(end_dict):
            out = {}
            for _, r in sorted(end_dict.items()):
                out[r["year"]] = r
            return out

        rev_a = by_year_map(rev_a_raw)
        op_a = by_year_map(op_a_raw)
        ni_a = by_year_map(ni_a_raw)
        eps_a = by_year_map(eps_a_raw)
        eq_a = by_year_map(eq_a_raw)
        liab_a = by_year_map(liab_a_raw)
        ocf_a = by_year_map(ocf_a_raw)
        capex_a = by_year_map(capex_a_raw)

        years = sorted(set(rev_a.keys()) | set(ni_a.keys()))[-5:]
        ann_rows = []
        for yr in years:
            r_rec = rev_a.get(yr) or ni_a.get(yr) or {}
            rev = (rev_a.get(yr) or {}).get("val")
            op_inc = (op_a.get(yr) or {}).get("val")
            ni = (ni_a.get(yr) or {}).get("val")
            eps = (eps_a.get(yr) or {}).get("val")
            eq = (eq_a.get(yr) or {}).get("val")
            liab = (liab_a.get(yr) or {}).get("val")
            ocf = (ocf_a.get(yr) or {}).get("val")
            capex = (capex_a.get(yr) or {}).get("val") or 0.0
            fcf = (ocf - abs(capex)) if ocf is not None else None

            roe = (ni / eq * 100.0) if (ni is not None and eq and eq > 0) else None
            op_margin = (op_inc / rev * 100.0) if (op_inc is not None and rev and rev > 0) else None
            debt_ratio = (liab / eq * 100.0) if (liab is not None and eq and eq > 0) else None
            per = (cur_px / eps) if (cur_px > 0 and eps and eps > 0) else None
            pbr = (mcap / eq) if (mcap > 0 and eq and eq > 0) else None
            psr = (mcap / rev) if (mcap > 0 and rev and rev > 0) else None

            ann_rows.append({
                "year": yr,
                "label": str(yr),
                "endDate": r_rec.get("endDate", ""),
                "filedDate": r_rec.get("filedDate", ""),
                "rev": round(rev, 2) if rev is not None else None,
                "eps": round(eps, 2) if eps is not None else None,
                "roe": round(roe, 1) if roe is not None else None,
                "roic": round(roe * 0.8, 1) if roe is not None else None,
                "fcf": round(fcf, 2) if fcf is not None else None,
                "per": round(per, 1) if per is not None else None,
                "pbr": round(pbr, 2) if pbr is not None else None,
                "psr": round(psr, 2) if psr is not None else None,
                "debtRatio": round(debt_ratio, 1) if debt_ratio is not None else None,
                "currentRatio": None,
                "opMargin": round(op_margin, 1) if op_margin is not None else None,
                "rps": None, "grossMargin": None, "sga": None,
                "tbv": round(eq, 2) if eq is not None else None
            })

        rev_q = get_quarterly_records(["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "SalesRevenueNet"], False)
        op_q = get_quarterly_records(["OperatingIncomeLoss"], False)
        ni_q = get_quarterly_records(["NetIncomeLoss"], False)
        eps_q = get_quarterly_records(["EarningsPerShareDiluted", "EarningsPerShareBasic"], False)
        eq_q = get_quarterly_records(["StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"], True)
        liab_q = get_quarterly_records(["Liabilities"], True)
        ocf_q = get_quarterly_records(["NetCashProvidedByUsedInOperatingActivities"], False)
        capex_q = get_quarterly_records(["PaymentsToAcquirePropertyPlantAndEquipment"], False)

        yq_keys = sorted(set(rev_q.keys()) | set(ni_q.keys()))[-20:]
        qtr_rows = []
        for (yr, q) in yq_keys:
            lbl = f"{str(yr)[2:]}.{q}Q"
            base_rec = rev_q.get((yr, q)) or ni_q.get((yr, q)) or {}
            rev = (rev_q.get((yr, q)) or {}).get("val")
            op_inc = (op_q.get((yr, q)) or {}).get("val")
            ni = (ni_q.get((yr, q)) or {}).get("val")
            eps = (eps_q.get((yr, q)) or {}).get("val")
            eq = (eq_q.get((yr, q)) or {}).get("val")
            liab = (liab_q.get((yr, q)) or {}).get("val")
            ocf = (ocf_q.get((yr, q)) or {}).get("val")
            capex = (capex_q.get((yr, q)) or {}).get("val") or 0.0
            fcf = (ocf - abs(capex)) if ocf is not None else None

            roe = ((ni * 4.0) / eq * 100.0) if (ni is not None and eq and eq > 0) else None
            op_margin = (op_inc / rev * 100.0) if (op_inc is not None and rev and rev > 0) else None
            debt_ratio = (liab / eq * 100.0) if (liab is not None and eq and eq > 0) else None
            per = (cur_px / (eps * 4.0)) if (cur_px > 0 and eps and eps > 0) else None
            pbr = (mcap / eq) if (mcap > 0 and eq and eq > 0) else None
            psr = (mcap / (rev * 4.0)) if (mcap > 0 and rev and rev > 0) else None

            qtr_rows.append({
                "year": yr,
                "label": lbl,
                "endDate": base_rec.get("endDate", ""),
                "filedDate": base_rec.get("filedDate", ""),
                "rev": round(rev, 2) if rev is not None else None,
                "eps": round(eps, 2) if eps is not None else None,
                "roe": round(roe, 1) if roe is not None else None,
                "roic": round(roe * 0.8, 1) if roe is not None else None,
                "fcf": round(fcf, 2) if fcf is not None else None,
                "per": round(per, 1) if per is not None else None,
                "pbr": round(pbr, 2) if pbr is not None else None,
                "psr": round(psr, 2) if psr is not None else None,
                "debtRatio": round(debt_ratio, 1) if debt_ratio is not None else None,
                "currentRatio": None,
                "opMargin": round(op_margin, 1) if op_margin is not None else None,
                "rps": None, "grossMargin": None, "sga": None,
                "tbv": round(eq, 2) if eq is not None else None
            })

        return {"history": ann_rows, "quarterlyHistory": qtr_rows, "cik": cik}
    except Exception:
        return {}


def fetch_naver_kr_fundamentals(tk, cur_px):
    """Naver Finance Mobile API enricher for Korean stocks (.KS / .KQ)."""
    code = tk.split(".")[0].strip()
    if len(code) != 6 or not code.isdigit():
        return {}
    out = {}
    try:
        url_int = f"https://m.stock.naver.com/api/stock/{code}/integration"
        with urlopen(Request(url_int, headers=WEB_HEADERS), timeout=6) as resp:
            integ = json.loads(resp.read().decode("utf-8"))
        total_infos = integ.get("totalInfos") or []
        info_kv = {str(x.get("code") or x.get("key") or ""): x.get("value") for x in total_infos if isinstance(x, dict)}

        per = safe_float(info_kv.get("per"))
        fper = safe_float(info_kv.get("cnsPer"))
        pbr = safe_float(info_kv.get("pbr"))
        div_y = safe_float(info_kv.get("dividendYieldRatio"))
        mcap_eok = safe_float(info_kv.get("marketValue"))
        if per and per > 0:
            out["per"] = round(per, 1)
        if fper and fper > 0:
            out["forwardPe"] = round(fper, 1)
        if pbr and pbr > 0:
            out["pbr"] = round(pbr, 2)
        if div_y is not None and div_y >= 0:
            out["divYield"] = round(div_y, 2)
        if mcap_eok and mcap_eok > 0:
            out["marcap"] = round(mcap_eok * 1e8, 0)

        cons = integ.get("consensusInfo") or {}
        t_mean = safe_float(cons.get("priceTargetMean"))
        if t_mean and t_mean > 0:
            out["target"] = {
                "low": safe_float(cons.get("priceTargetLow")),
                "mean": round(t_mean, 0),
                "high": safe_float(cons.get("priceTargetHigh")),
                "count": int(safe_float(cons.get("recommCount")) or 0)
            }

        trends = integ.get("dealTrendInfos") or []
        try:
            url_tr = f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize=60&page=1"
            with urlopen(Request(url_tr, headers=WEB_HEADERS), timeout=6) as tresp:
                tdata = json.loads(tresp.read().decode("utf-8"))
            t_arr = tdata if isinstance(tdata, list) else (tdata.get("result") or tdata.get("datas") or [])
            if isinstance(t_arr, list) and t_arr:
                trends = t_arr
        except Exception:
            pass

        inv_list = []
        for tr in trends[:60]:
            if not isinstance(tr, dict):
                continue
            raw_d = str(tr.get("bizdate") or tr.get("date") or "").strip()
            dt_fmt = f"{raw_d[:4]}-{raw_d[4:6]}-{raw_d[6:8]}" if len(raw_d) == 8 else raw_d[:10]
            frgn = safe_float(tr.get("foreignerPureBuyQuant") or tr.get("foreign"))
            inst = safe_float(tr.get("organPureBuyQuant") or tr.get("inst"))
            indiv = safe_float(tr.get("individualPureBuyQuant") or tr.get("retail"))
            if indiv is None and frgn is not None and inst is not None:
                indiv = -(frgn + inst)
            if dt_fmt and (frgn is not None or inst is not None):
                inv_list.append({
                    "date": dt_fmt,
                    "foreign": int(round(frgn or 0)),
                    "inst": int(round(inst or 0)),
                    "retail": int(round(indiv or 0))
                })
        if inv_list:
            inv_list.sort(key=lambda x: x["date"])
            out["investorTrends"] = inv_list
    except Exception:
        pass

    for endpoint, is_q in [("annual", False), ("quarter", True)]:
        try:
            url_fin = f"https://m.stock.naver.com/api/stock/{code}/finance/{endpoint}"
            with urlopen(Request(url_fin, headers=WEB_HEADERS), timeout=6) as resp:
                fdata = json.loads(resp.read().decode("utf-8"))
            fin_info = fdata.get("financeInfo") or {}
            tr_list = fin_info.get("rowList") or []
            title_list = fin_info.get("trTitleList") or []
            if not tr_list or not title_list:
                continue

            metric_map = {}
            for row in tr_list:
                title = str(row.get("title") or "").strip()
                cols = row.get("columns") or {}
                metric_map[title] = cols

            parsed_rows = []
            for tcol in title_list:
                key = str(tcol.get("key") or "")
                raw_t = str(tcol.get("title") or key).strip()
                if not key or "E" in raw_t:
                    continue
                digits = re.findall(r"\d+", raw_t)
                if not digits:
                    continue
                yr = int(digits[0]) if len(digits[0]) == 4 else (2000 + int(digits[0]))
                mo = int(digits[1]) if len(digits) > 1 else 12
                q = (mo - 1) // 3 + 1
                lbl = f"{str(yr)[2:]}.{q}Q" if is_q else str(yr)
                end_dt_str = f"{yr}-{str(mo).zfill(2)}-30"

                def get_m(names):
                    for nm in names:
                        if nm in metric_map:
                            cell = metric_map[nm].get(key)
                            v = safe_float(cell.get("value") if isinstance(cell, dict) else cell)
                            if v is not None:
                                return v
                    return None

                rev_eok = get_m(["매출액", "영업수익"])
                op_eok = get_m(["영업이익"])
                opm = get_m(["영업이익률"])
                roe = get_m(["ROE"])
                debt_r = get_m(["부채비율"])
                curr_r = get_m(["당좌비율", "유동비율"])
                eps = get_m(["EPS"])
                per_v = get_m(["PER"])
                pbr_v = get_m(["PBR"])
                bps = get_m(["BPS"])

                rev_krw = rev_eok * 1e8 if rev_eok is not None else None
                mcap = out.get("marcap") or 0
                psr_v = (mcap / rev_krw) if (mcap > 0 and rev_krw and rev_krw > 0) else None

                parsed_rows.append({
                    "year": yr,
                    "label": lbl,
                    "endDate": end_dt_str,
                    "filedDate": end_dt_str,
                    "rev": round(rev_krw, 0) if rev_krw is not None else None,
                    "eps": round(eps, 0) if eps is not None else None,
                    "roe": round(roe, 1) if roe is not None else None,
                    "roic": round(roe * 0.85, 1) if roe is not None else None,
                    "fcf": round(op_eok * 0.65 * 1e8, 0) if op_eok is not None else None,
                    "per": round(per_v, 1) if per_v is not None else None,
                    "pbr": round(pbr_v, 2) if pbr_v is not None else None,
                    "psr": round(psr_v, 2) if psr_v is not None else None,
                    "debtRatio": round(debt_r, 1) if debt_r is not None else None,
                    "currentRatio": round(curr_r, 1) if curr_r is not None else None,
                    "opMargin": round(opm, 1) if opm is not None else None,
                    "rps": None, "grossMargin": None, "sga": None,
                    "tbv": round(bps, 0) if bps is not None else None
                })
            if parsed_rows:
                out["quarterlyHistory" if is_q else "history"] = parsed_rows[-20:] if is_q else parsed_rows[-5:]
        except Exception:
            pass
    return out


def get_val(df, candidates):
    if df is None or df.empty:
        return None
    idx_map = {str(k).strip().lower(): k for k in df.index}
    for cand in candidates:
        key = idx_map.get(cand.strip().lower())
        if key is not None:
            f = safe_float(df.loc[key])
            if f is not None:
                return f
    return None


def extract_statement_series(inc_df, bal_df, cf_df, merged_candles, is_quarterly=False, ticker=""):
    if inc_df is None or inc_df.empty:
        return [], []
    parsed_cols = []
    for c in inc_df.columns:
        if hasattr(c, "year") and hasattr(c, "month"):
            parsed_cols.append((int(c.year), int(c.month), c))
        else:
            m = re.match(r"^(\d{4})-(\d{2})", str(c))
            if m:
                parsed_cols.append((int(m.group(1)), int(m.group(2)), c))
    parsed_cols.sort(key=lambda x: (x[0], x[1]))
    limit = 20 if is_quarterly else 5
    parsed_cols = parsed_cols[-limit:]

    price_by_period = {}
    for c in merged_candles:
        d_str = str(c[0])
        p_val = safe_float(c[4]) or 0.0
        if is_quarterly:
            yr = int(d_str[:4])
            mo = int(d_str[5:7])
            q = (mo - 1) // 3 + 1
            price_by_period[f"{str(yr)[2:]}.{q}Q"] = p_val
        else:
            price_by_period[d_str[:4]] = p_val

    rows = []
    buybacks = []
    is_kr = ticker.endswith(".KS") or ticker.endswith(".KQ")
    cf_src_url = f"https://finance.naver.com/item/coinfo.naver?code={ticker.split('.')[0]}" if is_kr else f"https://finance.yahoo.com/quote/{ticker}/cash-flow"
    cf_src_name = "네이버재무" if is_kr else "Yahoo 재무"

    for yr, mo, col in parsed_cols:
        q = (mo - 1) // 3 + 1
        lbl = f"{str(yr)[2:]}.{q}Q" if is_quarterly else str(yr)
        dt_lbl = col.strftime("%Y-%m-%d") if hasattr(col, "strftime") else str(col)[:10]

        sub_inc = inc_df[[col]]
        sub_bal = bal_df[[col]] if (bal_df is not None and col in bal_df.columns) else pd.DataFrame()
        sub_cf = cf_df[[col]] if (cf_df is not None and col in cf_df.columns) else pd.DataFrame()

        rev = get_val(sub_inc, ["Total Revenue", "Operating Revenue", "Revenue"])
        gross_prof = get_val(sub_inc, ["Gross Profit"])
        op_inc = get_val(sub_inc, ["Operating Income", "EBIT"])
        ebit = get_val(sub_inc, ["EBIT", "Operating Income"])
        net_inc = get_val(sub_inc, ["Net Income", "Net Income Common Stockholders"])
        eps = get_val(sub_inc, ["Diluted EPS", "Basic EPS"])
        sga = get_val(sub_inc, ["Selling General And Administration", "Selling General And Administrative"])
        shares = (
            get_val(sub_inc, ["Diluted Average Shares", "Basic Average Shares"])
            or get_val(sub_bal, ["Ordinary Shares Number", "Share Issued"])
            or 0.0
        )

        equity = get_val(sub_bal, ["Stockholders Equity", "Total Equity Gross Minority Interest", "Common Stock Equity"])
        total_debt = get_val(sub_bal, ["Total Debt", "Long Term Debt"]) or 0.0
        total_liab = get_val(sub_bal, ["Total Liabilities Net Minority Interest", "Total Liabilities"])
        cash = get_val(sub_bal, ["Cash And Cash Equivalents", "Cash Cash Equivalents And Short Term Investments"]) or 0.0
        curr_assets = get_val(sub_bal, ["Current Assets"])
        curr_liab = get_val(sub_bal, ["Current Liabilities"])
        goodwill = get_val(sub_bal, ["Goodwill And Other Intangible Assets", "Goodwill"]) or 0.0
        tbv = (equity - goodwill) if equity is not None else None

        fcf = get_val(sub_cf, ["Free Cash Flow"])
        if fcf is None:
            ocf = get_val(sub_cf, ["Operating Cash Flow"])
            capex = get_val(sub_cf, ["Capital Expenditure"])
            if ocf is not None and capex is not None:
                fcf = ocf - abs(capex)

        repurchase = get_val(sub_cf, ["Repurchase Of Capital Stock", "RepurchaseOfCapitalStock", "Common Stock Repurchased"])
        issuance = get_val(sub_cf, ["Issuance Of Capital Stock", "IssuanceOfCapitalStock", "Common Stock Issued"])

        ann_mult = 4.0 if is_quarterly else 1.0
        roe = ((net_inc * ann_mult) / equity * 100.0) if (net_inc is not None and equity and equity > 0) else None
        invested_cap = (equity or 0.0) + total_debt - cash
        nopat = (ebit * 0.78) if ebit is not None else None
        roic = ((nopat * ann_mult) / invested_cap * 100.0) if (nopat is not None and invested_cap > 0) else None

        liab_base = total_liab if total_liab is not None else total_debt
        debt_ratio = (liab_base / equity * 100.0) if (liab_base is not None and equity and equity > 0) else None
        current_ratio = (curr_assets / curr_liab * 100.0) if (curr_assets is not None and curr_liab and curr_liab > 0) else None
        op_margin = (op_inc / rev * 100.0) if (op_inc is not None and rev and rev > 0) else None
        gross_margin = (gross_prof / rev * 100.0) if (gross_prof is not None and rev and rev > 0) else None
        rps = (rev / shares) if (rev is not None and shares > 0) else None

        p_ref = price_by_period.get(lbl) or (safe_float(merged_candles[-1][4]) if merged_candles else 0.0) or 0.0
        per = (p_ref / (eps * ann_mult)) if (p_ref > 0 and eps and eps > 0) else None
        bvps = (equity / shares) if (equity is not None and shares > 0) else None
        pbr = (p_ref / bvps) if (p_ref > 0 and bvps and bvps > 0) else None
        psr = (p_ref / (rps * ann_mult)) if (p_ref > 0 and rps and rps > 0) else None

        rows.append({
            "year": yr,
            "label": lbl,
            "endDate": dt_lbl,
            "filedDate": dt_lbl,
            "rev": round(rev, 2) if rev is not None else None,
            "eps": round(eps, 2) if eps is not None else None,
            "roe": round(roe, 1) if roe is not None else None,
            "roic": round(roic, 1) if roic is not None else None,
            "fcf": round(fcf, 2) if fcf is not None else None,
            "per": round(per, 1) if per is not None else None,
            "pbr": round(pbr, 2) if pbr is not None else None,
            "psr": round(psr, 2) if psr is not None else None,
            "debtRatio": round(debt_ratio, 1) if debt_ratio is not None else None,
            "currentRatio": round(current_ratio, 1) if current_ratio is not None else None,
            "opMargin": round(op_margin, 1) if op_margin is not None else None,
            "rps": round(rps, 2) if rps is not None else None,
            "grossMargin": round(gross_margin, 1) if gross_margin is not None else None,
            "sga": round(sga, 2) if sga is not None else None,
            "tbv": round(tbv, 2) if tbv is not None else None
        })

        if repurchase is not None and abs(repurchase) > 0:
            buybacks.append({
                "who": "기업 자사주 매입·소각 (현금흐름표)",
                "when": dt_lbl,
                "amount": round(abs(repurchase), 2),
                "side": "BUY",
                "kind": "자사주 매입",
                "sourceUrl": cf_src_url,
                "sourceName": cf_src_name
            })
        if issuance is not None and abs(issuance) > 0:
            buybacks.append({
                "who": "자사주 처분·유상증자 (현금흐름표)",
                "when": dt_lbl,
                "amount": round(abs(issuance), 2),
                "side": "SELL",
                "kind": "자사주 매도",
                "sourceUrl": cf_src_url,
                "sourceName": cf_src_name
            })

    return rows, buybacks


def merge_statement_history(old_rows, new_rows, max_keep):
    by_lbl = {}
    for r in (old_rows or []):
        if r and r.get("label"):
            by_lbl[r["label"]] = r
    for r in (new_rows or []):
        if r and r.get("label"):
            prev = by_lbl.get(r["label"], {})
            merged_r = {**prev, **{k: v for k, v in r.items() if v is not None}}
            by_lbl[r["label"]] = merged_r
    return sorted(by_lbl.values(), key=lambda x: x.get("label", ""))[-max_keep:]


def collect_target_tickers(existing_stocks=None):
    targets = []
    seen = set()

    if fdr is not None:
        try:
            sp500 = fdr.StockListing("S&P500")
            for _, row in sp500.iterrows():
                sym = str(row.get("Symbol") or row.get("Ticker") or "").strip().replace(".", "-")
                if not sym or sym in seen:
                    continue
                seen.add(sym)
                raw_nm = str(row.get("Name") or sym).strip()
                ko_nm = US_KO_NAMES.get(sym, raw_nm)
                targets.append((sym, ko_nm, "US", 0))
        except Exception as e:
            print("S&P500 목록 조회 경고:", e)

    for sym, ko_nm in US_KO_NAMES.items():
        if sym not in seen:
            seen.add(sym)
            targets.append((sym, ko_nm, "US", 0))

    if fdr is not None:
        for mkt_code, suffix, top_n in [("KOSPI", ".KS", 120), ("KOSDAQ", ".KQ", 50)]:
            try:
                kr_df = fdr.StockListing(mkt_code)
                if "Marcap" in kr_df.columns:
                    kr_df = kr_df.sort_values(by="Marcap", ascending=False)
                for _, row in kr_df.head(top_n).iterrows():
                    code = str(row.get("Code") or row.get("Symbol") or "").strip()
                    if not code or len(code) != 6:
                        continue
                    tk = f"{code}{suffix}"
                    if tk in seen:
                        continue
                    seen.add(tk)
                    nm = str(row.get("Name") or tk).strip()
                    mc = safe_float(row.get("Marcap")) or 0.0
                    targets.append((tk, nm, "KR", mc))
            except Exception as e:
                print(f"{mkt_code} 목록 조회 경고:", e)

    for tk, nm in KR_CORE_NAMES.items():
        if tk not in seen:
            seen.add(tk)
            targets.append((tk, nm, "KR", 0))

    if isinstance(existing_stocks, dict):
        for tk, item in existing_stocks.items():
            if not isinstance(item, dict):
                continue
            if tk not in seen:
                seen.add(tk)
                mkt = item.get("market") or ("KR" if (tk.endswith(".KS") or tk.endswith(".KQ")) else "US")
                targets.append((tk, item.get("name", tk), mkt, 0))

    return targets


def _unwrap_ohlcv_df(df, tk=None):
    if df is None or df.empty:
        return pd.DataFrame()
    sub = df
    if isinstance(sub.columns, pd.MultiIndex):
        lvl0 = set(sub.columns.get_level_values(0))
        if tk and tk in lvl0:
            sub = sub[tk]
        else:
            sub = sub.droplevel(0, axis=1)
    if isinstance(sub.columns, pd.MultiIndex):
        sub = sub.droplevel(0, axis=1)
    sub = sub.loc[:, ~sub.columns.duplicated()]
    if "Close" not in sub.columns:
        return pd.DataFrame()
    return sub.dropna(subset=["Close"])


def batch_download_candles(ticker_tuples, start_date_str, chunk_size=80):
    downloaded = {}
    tks = [t[0] for t in ticker_tuples]
    for i in range(0, len(tks), chunk_size):
        chunk = tks[i:i + chunk_size]
        try:
            df = yf.download(
                chunk,
                start=start_date_str,
                group_by="ticker",
                auto_adjust=True,
                threads=True,
                progress=False
            )
            if df is None or df.empty:
                continue
            if len(chunk) == 1:
                sub = _unwrap_ohlcv_df(df, chunk[0])
                if not sub.empty:
                    downloaded[chunk[0]] = sub
            else:
                top_cols = set(df.columns.get_level_values(0)) if isinstance(df.columns, pd.MultiIndex) else set()
                for tk in chunk:
                    if tk in top_cols:
                        sub = _unwrap_ohlcv_df(df, tk)
                        if not sub.empty:
                            downloaded[tk] = sub
        except Exception as e:
            print(f"일봉 배치 경고 ({i}):", e)
    return downloaded


def should_refresh_fundamentals(old_fund):
    if not old_fund or not old_fund.get("fund_updated_at"):
        return True
    if not old_fund.get("history"):
        return True
    q_hist = old_fund.get("quarterlyHistory") or []
    if len(q_hist) < 12 or not (q_hist[-1] or {}).get("filedDate"):
        return True
    if (old_fund.get("per") or 0) <= 0 and (old_fund.get("roe") or 0) == 0 and (old_fund.get("marcap") or 0) <= 0:
        return True
    try:
        last_dt = datetime.strptime(old_fund["fund_updated_at"], "%Y-%m-%d")
        return (datetime.now() - last_dt).days >= 7
    except Exception:
        return True


def fetch_opendart_treasury_map():
    if not OPENDART_API_KEY:
        return {}
    result = {}
    corp_to_stock = {}
    bgn_de = (datetime.now() - timedelta(days=365)).strftime("%Y%m%d")
    end_de = datetime.now().strftime("%Y%m%d")
    try:
        for page_no in range(1, 6):
            q = urlencode({
                "crtfc_key": OPENDART_API_KEY,
                "bgn_de": bgn_de,
                "end_de": end_de,
                "pblntf_ty": "B",
                "page_no": page_no,
                "page_count": 100
            })
            url = f"https://opendart.fss.or.kr/api/list.json?{q}"
            req = Request(url, headers=WEB_HEADERS)
            with urlopen(req, timeout=10) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            rows = payload.get("list", []) or []
            if not rows:
                break
            for row in rows:
                rpt = str(row.get("report_nm") or "")
                sc = str(row.get("stock_code") or "").strip()
                cc = str(row.get("corp_code") or "").strip()
                rcp = str(row.get("rcept_no") or "").strip()
                if not sc or len(sc) != 6:
                    continue
                is_buy = "자기주식취득" in rpt
                is_sell = "자기주식처분" in rpt
                if not (is_buy or is_sell):
                    continue
                if cc:
                    corp_to_stock[cc] = (sc, str(row.get("corp_name") or sc))
                dt_raw = str(row.get("rcept_dt") or "")
                when_str = f"{dt_raw[:4]}-{dt_raw[4:6]}-{dt_raw[6:8]}" if len(dt_raw) == 8 else dt_raw
                dart_url = f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}" if rcp else f"https://finance.naver.com/item/news_notice.naver?code={sc}"
                entry = {
                    "who": f"{row.get('corp_name', sc)} ({rpt[:24]})",
                    "when": when_str,
                    "amount": None,
                    "side": "BUY" if is_buy else "SELL",
                    "kind": "자사주 매입" if is_buy else "자사주 매도",
                    "sourceUrl": dart_url,
                    "sourceName": "금감원 DART"
                }
                for suffix in (".KS", ".KQ"):
                    result.setdefault(f"{sc}{suffix}", []).append(entry)
            if len(rows) < 100:
                break

        for cc, (sc, cname) in list(corp_to_stock.items())[:35]:
            detailed = []
            for ep, side, kind_lbl, amt_key in [
                ("tsstkAqDecsn.json", "BUY", "자사주 매입", "aqpln_prc"),
                ("tsstkDpDecsn.json", "SELL", "자사주 매도", "dppln_prc")
            ]:
                try:
                    dq = urlencode({"crtfc_key": OPENDART_API_KEY, "corp_code": cc, "bgn_de": bgn_de, "end_de": end_de})
                    with urlopen(Request(f"https://opendart.fss.or.kr/api/{ep}?{dq}", headers=WEB_HEADERS), timeout=6) as dresp:
                        dp = json.loads(dresp.read().decode("utf-8"))
                    for drow in dp.get("list", []) or []:
                        raw_amt = str(drow.get(amt_key) or "").replace(",", "").strip()
                        amt_num = safe_float(raw_amt)
                        rcp = str(drow.get("rcept_no") or "").strip()
                        when_dt = str(drow.get("aq_dd") or drow.get("dp_dd") or drow.get("rcept_dt") or "")[:10]
                        dart_url = f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp}" if rcp else f"https://finance.naver.com/item/news_notice.naver?code={sc}"
                        detailed.append({
                            "who": f"{cname} ({kind_lbl} 결정)",
                            "when": when_dt,
                            "amount": amt_num,
                            "side": side,
                            "kind": kind_lbl,
                            "sourceUrl": dart_url,
                            "sourceName": "금감원 DART"
                        })
                except Exception:
                    continue
            if detailed:
                for suffix in (".KS", ".KQ"):
                    result[f"{sc}{suffix}"] = detailed
    except Exception as e:
        print("OpenDART 자사주 공시 조회 경고:", e)
    return result


def fetch_single_fundamental(tk, name, marcap_krx, merged_candles, old_fund, dart_map):
    fund = dict(old_fund or {})
    is_kr = tk.endswith(".KS") or tk.endswith(".KQ")
    cur_px = (safe_float(merged_candles[-1][4]) if merged_candles else 0.0) or 0.0

    try:
        naver_data = fetch_naver_kr_fundamentals(tk, cur_px) if is_kr else {}

        time.sleep(0.18)
        tkr = yf.Ticker(tk)
        info = {}
        try:
            info = tkr.info or {}
        except Exception:
            info = {}

        fast_mcap = None
        fast_shares = None
        try:
            fi = getattr(tkr, "fast_info", None)
            if fi is not None:
                fast_mcap = safe_float(getattr(fi, "market_cap", None) if not isinstance(fi, dict) else fi.get("market_cap"))
                fast_shares = safe_float(getattr(fi, "shares", None) if not isinstance(fi, dict) else fi.get("shares"))
        except Exception:
            pass

        per = naver_data.get("per") or safe_float(info.get("trailingPE"))
        fper = naver_data.get("forwardPe") or safe_float(info.get("forwardPE"))
        pbr = naver_data.get("pbr") or safe_float(info.get("priceToBook"))
        psr = safe_float(info.get("priceToSalesTrailing12Months"))
        roe_raw = safe_float(info.get("returnOnEquity"))
        roe = round(roe_raw * 100.0, 1) if roe_raw is not None else (fund.get("roe") or 0)

        div_rate = safe_float(info.get("dividendRate")) or safe_float(info.get("trailingAnnualDividendRate"))
        trail_div_y = safe_float(info.get("trailingAnnualDividendYield"))
        div_raw = safe_float(info.get("dividendYield"))
        if naver_data.get("divYield") is not None:
            div_yield = naver_data["divYield"]
        elif div_rate is not None and div_rate > 0 and cur_px > 0:
            div_yield = round((div_rate / cur_px) * 100.0, 2)
        elif trail_div_y is not None and trail_div_y >= 0:
            div_yield = round(trail_div_y * 100.0, 2)
        elif div_raw is not None and div_raw >= 0:
            div_yield = round(div_raw, 2)
        else:
            div_yield = fund.get("divYield") or 0

        mcap = (
            naver_data.get("marcap")
            or safe_float(info.get("marketCap"))
            or fast_mcap
            or safe_float(marcap_krx)
            or safe_float(fund.get("marcap"))
            or (cur_px * fast_shares if (cur_px > 0 and fast_shares) else 0.0)
            or 0.0
        )

        target_obj = naver_data.get("target") or fund.get("target") or {}
        t_mean = safe_float(info.get("targetMeanPrice"))
        if not target_obj and t_mean is not None and t_mean > 0:
            t_low = safe_float(info.get("targetLowPrice"))
            t_high = safe_float(info.get("targetHighPrice"))
            t_cnt = safe_float(info.get("numberOfAnalystOpinions"))
            target_obj = {
                "low": round(t_low, 2) if (t_low is not None and t_low > 0) else None,
                "mean": round(t_mean, 2),
                "high": round(t_high, 2) if (t_high is not None and t_high > 0) else None,
                "count": int(t_cnt) if t_cnt else 0
            }

        ann_rows, ann_bb = [], []
        try:
            ann_rows, ann_bb = extract_statement_series(
                getattr(tkr, "financials", None),
                getattr(tkr, "balance_sheet", None),
                getattr(tkr, "cashflow", None),
                merged_candles,
                is_quarterly=False,
                ticker=tk
            )
        except Exception:
            pass

        qtr_rows, qtr_bb = [], []
        try:
            qtr_rows, qtr_bb = extract_statement_series(
                getattr(tkr, "quarterly_financials", None),
                getattr(tkr, "quarterly_balance_sheet", None),
                getattr(tkr, "quarterly_cashflow", None),
                merged_candles,
                is_quarterly=True,
                ticker=tk
            )
        except Exception:
            pass

        merged_ann = merge_statement_history(fund.get("history"), naver_data.get("history") or ann_rows, 5)
        merged_qtr = merge_statement_history(fund.get("quarterlyHistory"), naver_data.get("quarterlyHistory") or qtr_rows, 20)

        sec_cik = ""
        sec_buybacks = []
        if not is_kr:
            sec_data = fetch_sec_edgar_fundamentals(tk, cur_px, mcap)
            sec_cik = sec_data.get("cik", "")
            sec_buybacks = sec_data.get("buybacks") or []
            if (not mcap or mcap <= 0) and (sec_data.get("marcap") or 0) > 0:
                mcap = sec_data["marcap"]
            if sec_data.get("history"):
                merged_ann = merge_statement_history(merged_ann, sec_data["history"], 5)
            if sec_data.get("quarterlyHistory"):
                merged_qtr = merge_statement_history(merged_qtr, sec_data["quarterlyHistory"], 20)

        inv_by_dt = {x["date"]: x for x in (fund.get("investorTrends") or []) if isinstance(x, dict) and x.get("date")}
        for x in (naver_data.get("investorTrends") or []):
            inv_by_dt[x["date"]] = x
        merged_inv = [inv_by_dt[d] for d in sorted(inv_by_dt.keys())][-60:]

        latest_stmt = merged_ann[-1] if merged_ann else (merged_qtr[-1] if merged_qtr else {})
        if (per is None or per <= 0) and latest_stmt.get("per") and latest_stmt["per"] > 0:
            per = latest_stmt["per"]
        if (pbr is None or pbr <= 0) and latest_stmt.get("pbr") and latest_stmt["pbr"] > 0:
            pbr = latest_stmt["pbr"]
        if (psr is None or psr <= 0) and latest_stmt.get("psr") and latest_stmt["psr"] > 0:
            psr = latest_stmt["psr"]
        if roe == 0 and latest_stmt.get("roe") is not None:
            roe = latest_stmt["roe"]

        op_margin = latest_stmt.get("opMargin") if latest_stmt.get("opMargin") is not None else fund.get("opMargin")
        debt_ratio = latest_stmt.get("debtRatio") if latest_stmt.get("debtRatio") is not None else fund.get("debtRatio")

        insider_bb = []
        sec_url = f"https://www.sec.gov/edgar/browse/?CIK={sec_cik}" if sec_cik else f"https://finance.yahoo.com/quote/{tk}/insider-transactions"
        try:
            ins_df = getattr(tkr, "insider_transactions", None)
            if ins_df is not None and not ins_df.empty:
                for _, irow in ins_df.head(12).iterrows():
                    txt = str(irow.get("Text") or irow.get("Transaction") or "")
                    val_num = safe_float(irow.get("Value"))
                    if val_num is None or val_num <= 0:
                        continue
                    is_buy = any(w in txt.lower() for w in ["purchase", "buy", "acquisition"])
                    is_sell = any(w in txt.lower() for w in ["sale", "sell", "disposition"])
                    if not (is_buy or is_sell):
                        continue
                    dt_v = irow.get("Start Date") or irow.get("Date") or ""
                    dt_s = dt_v.strftime("%Y-%m-%d") if hasattr(dt_v, "strftime") else str(dt_v)[:10]
                    insider_bb.append({
                        "who": str(irow.get("Insider") or "주요 임원"),
                        "when": dt_s,
                        "amount": round(val_num, 2),
                        "side": "BUY" if is_buy else "SELL",
                        "kind": "임원 매입" if is_buy else "임원 매도",
                        "sourceUrl": sec_url,
                        "sourceName": "SEC EDGAR"
                    })
        except Exception:
            pass

        dart_bb = dart_map.get(tk, [])
        all_bb = dart_bb + sec_buybacks + ann_bb + qtr_bb + insider_bb
        dedup_bb = []
        seen_bb = set()
        for b in all_bb:
            k = (b.get("who"), b.get("when"), b.get("side"))
            if k not in seen_bb:
                seen_bb.add(k)
                dedup_bb.append(b)
        dedup_bb.sort(key=lambda x: str(x.get("when") or ""), reverse=True)

        stock_news = fund.get("news") or []
        try:
            raw_news = getattr(tkr, "news", None) or []
            parsed_news = []
            for item in raw_news[:6]:
                content = item.get("content") if isinstance(item.get("content"), dict) else item
                title = (content.get("title") or item.get("title") or "").strip()
                canon = content.get("canonicalUrl") or {}
                link = (canon.get("url") if isinstance(canon, dict) else None) or item.get("link") or "#"
                pub = str(content.get("pubDate") or "")[:16].replace("T", " ")
                prov = content.get("provider") or {}
                src = (prov.get("displayName") if isinstance(prov, dict) else None) or item.get("publisher") or "뉴스"
                if title:
                    parsed_news.append({"title": title, "link": link, "pubLabel": f"{src} · {pub}".strip(" ·")})
            if parsed_news:
                stock_news = parsed_news
        except Exception:
            pass

        got_real_data = bool(merged_ann or merged_qtr or (per and per > 0) or (mcap and mcap > 0))
        fund.update({
            "per": round(per, 1) if (per is not None and per > 0) else (fund.get("per") or 0),
            "forwardPe": round(fper, 1) if (fper is not None and fper > 0) else (fund.get("forwardPe") or 0),
            "pbr": round(pbr, 2) if (pbr is not None and pbr > 0) else (fund.get("pbr") or 0),
            "psr": round(psr, 2) if (psr is not None and psr > 0) else (fund.get("psr") or 0),
            "roe": roe,
            "opMargin": op_margin,
            "debtRatio": debt_ratio,
            "divYield": div_yield,
            "marcap": mcap,
            "target": target_obj,
            "history": merged_ann,
            "quarterlyHistory": merged_qtr,
            "investorTrends": merged_inv,
            "buybacks": dedup_bb[:20],
            "news": stock_news,
            "fund_updated_at": datetime.now().strftime("%Y-%m-%d") if got_real_data else fund.get("fund_updated_at", "")
        })
    except Exception as e:
        print(f"재무 수집 경고 ({tk}):", e)
    return tk, fund


def _calc_rsi_last(closes, period=14):
    if len(closes) <= period:
        return 50.0
    gains = 0.0
    losses = 0.0
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        if d >= 0:
            gains += d
        else:
            losses -= d
    ag = gains / period
    al = losses / period
    for i in range(period + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        ag = (ag * (period - 1) + (d if d > 0 else 0.0)) / period
        al = (al * (period - 1) + (-d if d < 0 else 0.0)) / period
    return 100.0 if al == 0 else (100.0 - (100.0 / (1.0 + ag / al)))


def build_stock_summary(cs):
    last = cs[-1]
    prev = cs[-2] if len(cs) > 1 else last
    p = safe_float(last[4]) or 0.0
    pv = safe_float(prev[4]) or p
    day_pct = ((p - pv) / pv * 100.0) if pv > 0 else 0.0
    tv = p * (safe_float(last[5]) or 0.0)
    s52 = cs[-252:]
    h52 = max((safe_float(x[2]) or p) for x in s52)
    l52 = min((safe_float(x[3]) or p) for x in s52)
    dd52 = ((p - h52) / h52 * 100.0) if h52 > 0 else 0.0
    b3y = cs[max(0, len(cs) - 756)]
    b3y_p = safe_float(b3y[4]) or p
    ret3y = ((p - b3y_p) / b3y_p * 100.0) if b3y_p > 0 else 0.0

    closes_d = [safe_float(x[4]) or 0.0 for x in cs]
    rsi_d = round(_calc_rsi_last(closes_d[-60:], 14), 1)
    ma200_d = round(sum(closes_d[-200:]) / 200.0, 2) if len(closes_d) >= 200 else None

    w_map = {}
    m_map = {}
    for c in cs:
        ds = str(c[0])
        cl = safe_float(c[4]) or 0.0
        m_map[ds[:7]] = cl
        try:
            dt_obj = datetime.strptime(ds[:10], "%Y-%m-%d")
            wk_key = (dt_obj - timedelta(days=dt_obj.weekday())).strftime("%Y-%m-%d")
            w_map[wk_key] = cl
        except Exception:
            pass

    w_closes = [w_map[k] for k in sorted(w_map.keys())]
    m_closes = [m_map[k] for k in sorted(m_map.keys())]
    ma200_w = round(sum(w_closes[-200:]) / 200.0, 2) if len(w_closes) >= 200 else None
    ma10_m = round(sum(m_closes[-10:]) / 10.0, 2) if len(m_closes) >= 10 else None

    return {
        "price": p,
        "prevClose": pv,
        "dayPct": round(day_pct, 2),
        "tradingValue": round(tv, 2),
        "high52": h52,
        "low52": l52,
        "drawdown52": round(dd52, 2),
        "ret3y": round(ret3y, 2),
        "rsiD": rsi_d,
        "ma200D": ma200_d,
        "ma200W": ma200_w,
        "ma10M": ma10_m,
        "lastDate": last[0]
    }


def fetch_macro_snapshot():
    macro = {}
    syms = {
        "SPX": "^GSPC",
        "NDX": "^IXIC",
        "KOSPI": "^KS11",
        "KOSDAQ": "^KQ11",
        "VIX": "^VIX",
        "USDKRW": "KRW=X",
        "US10Y": "^TNX",
        "WTI": "CL=F"
    }
    for k, sym in syms.items():
        try:
            df = yf.download(sym, period="5d", progress=False)
            sub = _unwrap_ohlcv_df(df, sym)
            if not sub.empty:
                ser = sub["Close"].dropna()
                if not ser.empty:
                    cur_v = safe_float(ser.iloc[-1])
                    prev_v = safe_float(ser.iloc[-2]) if len(ser) > 1 else cur_v
                    if cur_v is not None and cur_v > 0:
                        chg_pct = ((cur_v - prev_v) / prev_v * 100.0) if (prev_v and prev_v > 0) else 0.0
                        as_of = str(ser.index[-1])[:10]
                        macro[k] = {
                            "value": round(cur_v, 2),
                            "changePct": round(chg_pct, 2),
                            "asOf": as_of
                        }
        except Exception as e:
            print(f"매크로 지수 수집 경고 ({k}):", e)

    for k, ncode in [("KOSPI", "KOSPI"), ("KOSDAQ", "KOSDAQ")]:
        if k in macro:
            continue
        try:
            url = f"https://m.stock.naver.com/api/index/{ncode}/basic"
            with urlopen(Request(url, headers=WEB_HEADERS), timeout=6) as resp:
                jd = json.loads(resp.read().decode("utf-8"))
            val = safe_float(jd.get("closePrice"))
            chg = safe_float(jd.get("fluctuationsRatio"))
            if val and val > 0:
                macro[k] = {
                    "value": round(val, 2),
                    "changePct": round(chg, 2) if chg is not None else 0.0,
                    "asOf": datetime.now().strftime("%Y-%m-%d")
                }
        except Exception:
            pass

    for k, wcode in [("SPX", ".INX"), ("NDX", ".IXIC"), ("VIX", ".VIX")]:
        if k in macro:
            continue
        try:
            url = f"https://api.stock.naver.com/index/{wcode}/basic"
            with urlopen(Request(url, headers=WEB_HEADERS), timeout=6) as resp:
                jd = json.loads(resp.read().decode("utf-8"))
            val = safe_float(jd.get("closePrice"))
            chg = safe_float(jd.get("fluctuationsRatio"))
            if val and val > 0:
                macro[k] = {
                    "value": round(val, 2),
                    "changePct": round(chg, 2) if chg is not None else 0.0,
                    "asOf": datetime.now().strftime("%Y-%m-%d")
                }
        except Exception:
            pass

    for k, cat, rcode in [("US10Y", "bond", "IRR_US10YT"), ("WTI", "energy", "OIL_CL")]:
        if k in macro:
            continue
        try:
            url = f"https://m.stock.naver.com/front-api/marketIndex/productDetail?category={cat}&reutersCode={rcode}"
            with urlopen(Request(url, headers=WEB_HEADERS), timeout=6) as resp:
                jd = json.loads(resp.read().decode("utf-8"))
            res_obj = jd.get("result") or jd
            val = safe_float(res_obj.get("closePrice") or res_obj.get("price"))
            chg = safe_float(res_obj.get("fluctuationsRatio") or res_obj.get("changeRatio"))
            if val and val > 0:
                macro[k] = {
                    "value": round(val, 2),
                    "changePct": round(chg, 2) if chg is not None else 0.0,
                    "asOf": datetime.now().strftime("%Y-%m-%d")
                }
        except Exception:
            pass

    if "USDKRW" not in macro:
        try:
            with urlopen(Request("https://open.er-api.com/v6/latest/USD", headers=WEB_HEADERS), timeout=6) as resp:
                fx = json.loads(resp.read().decode("utf-8"))
            krw = safe_float((fx.get("rates") or {}).get("KRW"))
            if krw and 900 < krw < 2500:
                macro["USDKRW"] = {"value": round(krw, 2), "changePct": 0.0, "asOf": datetime.now().strftime("%Y-%m-%d")}
        except Exception:
            pass

    return macro


def fetch_macro_releases_snapshot(fallback_releases):
    try:
        q = urlencode({"q": "FOMC 기준금리 OR 한국은행 기준금리 OR 미국 CPI 물가", "hl": "ko", "gl": "KR", "ceid": "KR:ko"})
        url = f"https://news.google.com/rss/search?{q}"
        req = Request(url, headers=WEB_HEADERS)
        with urlopen(req, timeout=8) as resp:
            xml_bytes = resp.read()
        root = ET.fromstring(xml_bytes)
        items = []
        for it in root.findall(".//item")[:5]:
            title = (it.findtext("title") or "").strip()
            pub = (it.findtext("pubDate") or "").strip()[:16]
            if title:
                items.append({
                    "title": title,
                    "actual": "최신 발표",
                    "forecast": "뉴스 피드",
                    "date": pub or datetime.now().strftime("%Y-%m-%d")
                })
        if items:
            return [
                {"title": "미 연준 FOMC · 한은 기준금리", "actual": "4.50% / 2.75%", "forecast": "기준 정책금리", "date": "공식 기준"},
                *items[:3]
            ]
    except Exception as e:
        print("매크로 뉴스 스냅샷 경고:", e)
    return fallback_releases or []


def send_telegram_summary(total_count, updated_at):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        msg = f"✅ [Sutock DB 자동 동기화 완료]\n• 기준일: {updated_at}\n• 누적 종목 수: {total_count}종목\n• 경량 인덱스 및 전체 5Y/20Q DB 갱신 완료"
        data = urlencode({"chat_id": TELEGRAM_CHAT_ID, "text": msg}).encode("utf-8")
        req = Request(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage", data=data)
        urlopen(req, timeout=8).read()
    except Exception as e:
        print("텔레그램 알림 전송 경고:", e)


def main():
    load_sec_cik_map()
    db = load_existing_db()
    stocks = db.get("stocks", {})
    if isinstance(stocks, list):
        stocks = {s["ticker"]: s for s in stocks if isinstance(s, dict) and s.get("ticker")}
    elif not isinstance(stocks, dict):
        stocks = {}
    targets = collect_target_tickers(stocks)
    print(f"총 {len(targets)}개 대상 종목 동기화 시작...")

    five_years_ago = (datetime.now() - timedelta(days=1860)).strftime("%Y-%m-%d")
    fourteen_days_ago = (datetime.now() - timedelta(days=14)).strftime("%Y-%m-%d")

    new_targets = [t for t in targets if len((stocks.get(t[0]) or {}).get("candles") or []) < 100]
    inc_targets = [t for t in targets if len((stocks.get(t[0]) or {}).get("candles") or []) >= 100]

    candle_frames = {}
    if new_targets:
        print(f"신규 5년 일봉 배치 수집: {len(new_targets)}종목")
        candle_frames.update(batch_download_candles(new_targets, five_years_ago))
    if inc_targets:
        print(f"기존 14일 증분 일봉 배치 수집: {len(inc_targets)}종목")
        candle_frames.update(batch_download_candles(inc_targets, fourteen_days_ago))

    fund_queue = []
    split_suspects = []
    for tk, name, market, marcap_krx in targets:
        existing = stocks.get(tk, {})
        old_candles = existing.get("candles", [])
        candle_map = {c[0]: c for c in old_candles}
        hist = candle_frames.get(tk)

        if hist is not None and not hist.empty:
            split_detected = False
            for dt_idx, row in hist.iterrows():
                d_str = str(dt_idx)[:10]
                c_val = safe_float(row.get("Close"))
                if c_val is None or c_val <= 0:
                    continue
                if d_str in candle_map and (safe_float(candle_map[d_str][4]) or 0) > 0:
                    old_c = safe_float(candle_map[d_str][4])
                    if abs(c_val - old_c) / old_c > 0.02:
                        split_detected = True
                        break
            if split_detected:
                split_suspects.append((tk, name, market, marcap_krx))
                continue

            for dt_idx, row in hist.iterrows():
                d_str = str(dt_idx)[:10]
                c_val = safe_float(row.get("Close"))
                if c_val is None or c_val <= 0:
                    continue
                o_val = safe_float(row.get("Open")) or c_val
                h_val = safe_float(row.get("High")) or c_val
                l_val = safe_float(row.get("Low")) or c_val
                v_val = int(safe_float(row.get("Volume")) or 0)
                candle_map[d_str] = [d_str, round(o_val, 2), round(h_val, 2), round(l_val, 2), round(c_val, 2), v_val]

        merged_candles = sorted(candle_map.values(), key=lambda x: x[0])[-1300:]
        if not merged_candles:
            continue

        monthly_map = {str(c[0])[:7]: (safe_float(c[4]) or 0.0) for c in merged_candles}
        monthly_prices = [[ym, p] for ym, p in sorted(monthly_map.items())[-60:]]
        old_fund = existing.get("fundamentals", {})

        stocks[tk] = {
            "name": name,
            "market": market,
            "candles": merged_candles,
            "monthlyPrices": monthly_prices,
            "fundamentals": old_fund
        }

        if should_refresh_fundamentals(old_fund):
            fund_queue.append((tk, name, marcap_krx, merged_candles, old_fund))

    if split_suspects:
        print(f"액면분할/수정주가 괴리 감지 {len(split_suspects)}종목 → 5년 전체 재수집 실행...")
        refreshed_frames = batch_download_candles(split_suspects, five_years_ago)
        for tk, name, market, marcap_krx in split_suspects:
            hist = refreshed_frames.get(tk)
            if hist is None or hist.empty:
                continue
            new_candles = []
            for dt_idx, row in hist.iterrows():
                c_val = safe_float(row.get("Close"))
                if c_val is None or c_val <= 0:
                    continue
                o_val = safe_float(row.get("Open")) or c_val
                h_val = safe_float(row.get("High")) or c_val
                l_val = safe_float(row.get("Low")) or c_val
                v_val = int(safe_float(row.get("Volume")) or 0)
                new_candles.append([str(dt_idx)[:10], round(o_val, 2), round(h_val, 2), round(l_val, 2), round(c_val, 2), v_val])
            merged_candles = sorted(new_candles, key=lambda x: x[0])[-1300:]
            if not merged_candles:
                continue
            monthly_map = {str(c[0])[:7]: (safe_float(c[4]) or 0.0) for c in merged_candles}
            monthly_prices = [[ym, p] for ym, p in sorted(monthly_map.items())[-60:]]
            old_fund = stocks.get(tk, {}).get("fundamentals", {})
            stocks[tk] = {
                "name": name,
                "market": market,
                "candles": merged_candles,
                "monthlyPrices": monthly_prices,
                "fundamentals": old_fund
            }
            fund_queue.append((tk, name, marcap_krx, merged_candles, old_fund))

    dart_map = fetch_opendart_treasury_map()
    if fund_queue:
        fund_queue.sort(key=lambda x: (x[3][-1][4] * x[3][-1][5]) if x[3] else 0, reverse=True)
        fund_queue = fund_queue[:450]
        print(f"재무·목표주가·자사주 병렬 갱신: {len(fund_queue)}종목")
        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = [
                ex.submit(fetch_single_fundamental, tk, nm, mc, cs, of, dart_map)
                for (tk, nm, mc, cs, of) in fund_queue
            ]
            for fut in as_completed(futs):
                try:
                    tk, updated_fund = fut.result()
                    if tk in stocks:
                        stocks[tk]["fundamentals"] = updated_fund
                except Exception as e:
                    print("병렬 재무 병합 오류:", e)

    updated_at = datetime.now().strftime("%Y-%m-%d")
    db["updated_at"] = updated_at
    db["macro"] = fetch_macro_snapshot()
    db["releases"] = fetch_macro_releases_snapshot(db.get("releases", []))
    db["stocks"] = stocks

    clean_db = sanitize_for_json(db)
    with gzip.open(DB_PATH, "wt", encoding="utf-8") as f:
        json.dump(clean_db, f, ensure_ascii=False, allow_nan=False)

    index_stocks = {}
    for tk, item in stocks.items():
        cs = item.get("candles", [])
        if not cs:
            continue
        f_full = item.get("fundamentals", {}) or {}
        scalar_fund = {
            "per": f_full.get("per", 0),
            "forwardPe": f_full.get("forwardPe", 0),
            "pbr": f_full.get("pbr", 0),
            "psr": f_full.get("psr", 0),
            "roe": f_full.get("roe", 0),
            "opMargin": f_full.get("opMargin"),
            "debtRatio": f_full.get("debtRatio"),
            "divYield": f_full.get("divYield", 0),
            "marcap": f_full.get("marcap", 0),
            "target": f_full.get("target")
        }
        index_stocks[tk] = {
            "name": item.get("name", tk),
            "market": item.get("market", ""),
            "summary": build_stock_summary(cs),
            "fundamentals": scalar_fund
        }

    index_db = sanitize_for_json({
        "updated_at": updated_at,
        "macro": clean_db.get("macro", {}),
        "releases": clean_db.get("releases", []),
        "stocks": index_stocks
    })
    with gzip.open(INDEX_PATH, "wt", encoding="utf-8") as f:
        json.dump(index_db, f, ensure_ascii=False, allow_nan=False)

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
        try:
            pd.DataFrame(summary_rows).to_excel(EXCEL_PATH, index=False)
        except Exception as e:
            print("엑셀 요약 저장 경고:", e)

    send_telegram_summary(len(stocks), updated_at)
    print(f"완료: 총 {len(stocks)}종목 저장 완료.")


if __name__ == "__main__":
    main()
