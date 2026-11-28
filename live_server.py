#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
KOSPI RS 주도주 검색기 - 코스피·코스닥 전 종목 + 4개월(80거래일, 금일 포함) 무료 전수 스캔 서버
- 키움 API 키 불필요 / 비용 0원
- Pass 1: 코스피 + 코스닥 보통주 전 종목(약 2,350개) 최근 4개월(80~90거래일, 금일 포함) 전수 스캔
- Pass 2: 4개월 내 거래대금 1,000억 이상 장대양봉 출현 전 종목 + 삼성전자 + 코스피 240일(1년) 일봉 확장 수집
- 스레드별 HTTPS Keep-Alive 연결로 고속 전수 스캔 및 실시간 진행률(/api/status) 제공
"""

import json
import math
import os
import re
import socket
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CACHE_FILE = os.path.join(BASE_DIR, "live_market_data.json")
DEFAULT_PORT = 8090

NAVER_BASE = "https://m.stock.naver.com"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Referer": "https://m.stock.naver.com/",
    "Accept": "application/json, text/plain, */*",
}

_fetch_lock = threading.Lock()
_fetch_status = {
    "running": False,
    "progress": 0,
    "message": "대기 중",
    "lastError": None,
}


def naver_get_json(path, retries=2):
    url = f"{NAVER_BASE}{path}"
    last_err = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            last_err = e
            time.sleep(0.2 * (attempt + 1))
    raise last_err


def parse_num(val):
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = re.sub(r"[^0-9.\-]", "", str(val))
    if not s or s == "-":
        return 0.0
    try:
        return float(s)
    except ValueError:
        return 0.0


def infer_security_type(code, name, stock_end_type=""):
    et = (stock_end_type or "").lower()
    nm = (name or "").strip()
    nm_up = nm.upper()
    if et == "etn" or "ETN" in nm_up or re.match(r"^[57]\d{5}$", code):
        return "ETN"
    etf_brands = (
        "KODEX", "TIGER", "KBSTAR", "RISE", "ACE", "SOL", "HANARO", "KOSEF",
        "ARIRANG", "PLUS", "TIMEFOLIO", "WOORI", "FOCUS", "TREX", "KOACT",
        "UNICORN", "1Q", "BNK", "마이티", "파워", "히어로즈", "에셋플러스",
    )
    if et == "etf" or "ETF" in nm_up or any(nm_up.startswith(b) for b in etf_brands):
        return "ETF"
    if "스팩" in nm or "SPAC" in nm_up or "기업인수목적" in nm:
        return "SPAC"
    # Preferred shares: 6-char code NOT ending in '0' (e.g. 005935, 00680K, 0220WL)
    if len(code) == 6 and not code.endswith("0"):
        return "PREF"
    if nm.endswith("우") or re.search(r"우[ABC)]?$", nm) or "우(" in nm:
        if not code.endswith("0"):
            return "PREF"
    # Exclude REITs, infrastructure funds (맥쿼리인프라, KB발해인프라), and fund classes (X클래스),
    # while keeping real operating companies like NICE인프라(063570) & 바이오인프라(199730)!
    if nm.endswith("리츠") or "클래스" in nm or "펀드" in nm or code in ("088980", "415640"):
        return "ETC"
    return "COMMON"


def fetch_index_history(symbol="KOSPI", pages=4, page_size=60):
    rows_by_date = {}
    for page in range(1, pages + 1):
        try:
            items = naver_get_json(f"/api/index/{symbol}/price?pageSize={page_size}&page={page}")
            if not isinstance(items, list) or not items:
                break
            for it in items:
                d = it.get("localTradedAt")
                c = parse_num(it.get("closePrice"))
                if d and c > 0:
                    rows_by_date[d] = c
        except Exception:
            break
    dates = sorted(rows_by_date.keys())
    return dates, [rows_by_date[d] for d in dates]


def parse_price_items(items, latest_exact_tv_eok=None, is_first_page=False):
    out = {}
    for idx, it in enumerate(items):
        d = it.get("localTradedAt")
        c = parse_num(it.get("closePrice"))
        if not d or c <= 0:
            continue
        o = parse_num(it.get("openPrice")) or c
        h = parse_num(it.get("highPrice")) or max(o, c)
        l = parse_num(it.get("lowPrice")) or min(o, c)
        vol = parse_num(it.get("accumulatedTradingVolume"))
        chg = parse_num(it.get("fluctuationsRatio"))
        typical_price = (o + h + l + c * 2.0) / 5.0
        tv_eok = round((vol * typical_price) / 1e8, 1)
        if is_first_page and idx == 0 and latest_exact_tv_eok is not None and latest_exact_tv_eok > 0:
            tv_eok = round(latest_exact_tv_eok, 1)
        out[d] = {
            "date": d,
            "open": int(round(o)),
            "high": int(round(h)),
            "low": int(round(l)),
            "close": int(round(c)),
            "tradingValue": tv_eok,
            "dayChangePct": round(chg, 2),
        }
    return out


def fetch_stock_pages(code, page_list, page_size=60, latest_exact_tv_eok=None):
    rows_by_date = {}
    for page in page_list:
        try:
            items = naver_get_json(f"/api/stock/{code}/price?pageSize={page_size}&page={page}")
            if not isinstance(items, list) or not items:
                break
            rows_by_date.update(parse_price_items(items, latest_exact_tv_eok, is_first_page=(page == 1)))
            if len(items) < page_size:
                break
        except Exception:
            break
    return rows_by_date


def fetch_annual_revenue_info(code):
    """Fetch latest confirmed (non-consensus) annual revenue (or 영업수익) & operating profit in 억원."""
    try:
        data = naver_get_json(f"/api/stock/{code}/finance/annual", retries=1)
        fi = data.get("financeInfo") if isinstance(data, dict) else None
        if not fi:
            return {"revenueEok": None, "revenueYear": None, "opProfitEok": None}

        tr_list = fi.get("trTitleList") or []
        confirmed_cols = [c for c in tr_list if str(c.get("isConsensus", "N")).upper() != "Y"]
        confirmed_cols.sort(key=lambda c: str(c.get("key") or ""), reverse=True)
        row_list = fi.get("rowList") or []

        def _extract_row(keywords):
            target = None
            for row in row_list:
                title = str(row.get("title") or "").replace(" ", "")
                if any(k in title for k in keywords):
                    target = row
                    break
            if not target:
                return None, None
            cols = target.get("columns") or {}
            for c in confirmed_cols:
                k = c.get("key")
                raw = (cols.get(k) or {}).get("value")
                if raw is not None and str(raw).strip() not in ("", "-", "N/A"):
                    val = parse_num(raw)
                    return round(val, 1), str(c.get("title") or k).rstrip(".")
            return None, None

        rev_eok, rev_year = _extract_row(["매출액", "영업수익", "이자수익"])
        op_eok, _ = _extract_row(["영업이익"])
        return {"revenueEok": rev_eok, "revenueYear": rev_year, "opProfitEok": op_eok}
    except Exception:
        return {"revenueEok": None, "revenueYear": None, "opProfitEok": None}


def fetch_all_market_common_stocks():
    """Fetch 100% of listed KOSPI and KOSDAQ COMMON stocks (excluding ETF/ETN/SPAC/PREF)."""
    markets = ["KOSPI", "KOSDAQ"]
    all_stocks = {}
    counts = {"KOSPI": 0, "KOSDAQ": 0}

    # First check totalCount per market
    page_tasks = []
    for mkt in markets:
        meta = naver_get_json(f"/api/stocks/marketValue/{mkt}?page=1&pageSize=100")
        total_cnt = int(meta.get("totalCount") or 0)
        total_pages = max(1, math.ceil(total_cnt / 100))
        _ingest_market_items(mkt, meta.get("stocks", []), all_stocks)
        for p in range(2, total_pages + 1):
            page_tasks.append((mkt, p))

    def _fetch_page(mkt, p):
        data = naver_get_json(f"/api/stocks/marketValue/{mkt}?page={p}&pageSize=100")
        return mkt, data.get("stocks", []) if isinstance(data, dict) else []

    with ThreadPoolExecutor(max_workers=12) as ex:
        futs = [ex.submit(_fetch_page, mkt, p) for mkt, p in page_tasks]
        for f in as_completed(futs):
            try:
                mkt, items = f.result()
                _ingest_market_items(mkt, items, all_stocks)
            except Exception:
                continue

    for st in all_stocks.values():
        counts[st["market"]] = counts.get(st["market"], 0) + 1

    return list(all_stocks.values()), counts


def _ingest_market_items(mkt, items, target_dict):
    for it in items:
        code = str(it.get("itemCode") or "").strip().upper()
        name = str(it.get("stockName") or "").strip()
        # Accept both classic 6-digit codes (005930) AND new KRX alphanumeric codes (0126Z0, 0035S0, etc.)!
        if not re.match(r"^[0-9A-Z]{6}$", code) or not name:
            continue
        end_type = str(it.get("stockEndType") or "").lower()
        if end_type and end_type != "stock":
            continue
        sec_type = infer_security_type(code, name, end_type)
        if sec_type != "COMMON" and code != "005930":
            continue
        tv_million = parse_num(it.get("accumulatedTradingValue"))
        tv_eok = round(tv_million / 100.0, 1) if tv_million > 0 else 0.0
        target_dict[code] = {
            "code": code,
            "name": name,
            "market": mkt,
            "type": sec_type,
            "sector": mkt,
            "group": mkt,
            "profit": True,
            "todayTvEok": tv_eok,
        }


def collect_live_dataset():
    """Full-market KOSPI + KOSDAQ 4-month (80+ trading days, incl. today) scan."""
    global _fetch_status
    with _fetch_lock:
        t0 = time.time()
        _fetch_status = {"running": True, "progress": 2, "message": "코스피 지수 및 전 종목 목록 수집 중...", "lastError": None}
        try:
            dates, kospi = fetch_index_history("KOSPI", pages=4, page_size=60)
            if not dates:
                raise RuntimeError("코스피 지수 데이터를 불러오지 못했습니다.")

            all_common, mkt_counts = fetch_all_market_common_stocks()
            total_universe = len(all_common)
            _fetch_status.update({
                "progress": 10,
                "message": f"코스피({mkt_counts['KOSPI']})·코스닥({mkt_counts['KOSDAQ']}) 전 종목 {total_universe:,}개 4개월(80일) 전수 스캔 중...",
            })

            # Pass 1: Fetch 2 pages x 45 days = 90 trading days (> 4 months / 80 trading days, incl. today) for ALL common stocks
            matched_pass1 = []
            samsung_rows = None
            scanned = 0

            def _scan_4m(cand):
                rows = fetch_stock_pages(
                    cand["code"],
                    page_list=[1, 2],
                    page_size=45,
                    latest_exact_tv_eok=cand["todayTvEok"] if cand["todayTvEok"] > 0 else None,
                )
                return cand, rows

            with ThreadPoolExecutor(max_workers=24) as ex:
                futs = [ex.submit(_scan_4m, c) for c in all_common]
                for f in as_completed(futs):
                    scanned += 1
                    if scanned % 40 == 0 or scanned == total_universe:
                        pct = 10 + int((scanned / max(1, total_universe)) * 68)
                        _fetch_status.update({
                            "progress": pct,
                            "message": f"전 종목 4개월 전수 스캔 중... ({scanned:,} / {total_universe:,}종목)",
                        })
                    try:
                        cand, rows = f.result()
                        if not rows:
                            continue
                        if cand["code"] == "005930":
                            samsung_rows = rows
                        sorted_bars = [rows[d] for d in sorted(rows.keys())]
                        recent_85 = sorted_bars[-85:]
                        # Keep any stock with >= 1,000억 & (body >= 4.0% OR gap-up yangbong dayChange >= 4.5%) OR >= 1,400억 positive candle in recent 85d
                        has_4m_breakout = any(
                            (
                                b["tradingValue"] >= 1000
                                and b["close"] > b["open"]
                                and b["open"] > 0
                                and (
                                    ((b["close"] - b["open"]) / b["open"]) * 100 >= 4.0
                                    or b.get("dayChangePct", 0) >= 4.5
                                )
                            )
                            or (b["tradingValue"] >= 1400 and b["close"] > b["open"])
                            for b in recent_85
                        )
                        if has_4m_breakout or cand["todayTvEok"] >= 1500 or cand["code"] == "005930":
                            matched_pass1.append((cand, rows))
                    except Exception:
                        continue

            # Pass 2: Extend matched stocks (and Samsung 005930) to full 240 trading days (1 year) for exact prior box & RS chart!
            total_p2 = len(matched_pass1)
            _fetch_status.update({
                "progress": 80,
                "message": f"4개월 기준봉 후보 {total_p2}개 종목 1년(240일) 일봉 확장 수집 중...",
            })

            stocks = []
            done_p2 = 0

            def _extend_1y(cand, existing_rows):
                # Fetch pages 2,3,4 at pageSize=60 to guarantee full 240 trading days + confirmed annual revenue
                extra = fetch_stock_pages(cand["code"], page_list=[2, 3, 4], page_size=60)
                fin = fetch_annual_revenue_info(cand["code"])
                merged = dict(extra)
                merged.update(existing_rows)  # Preserve exact latest tradingValue from Pass 1
                series = [merged[d] for d in sorted(merged.keys())]
                return cand, series, fin

            with ThreadPoolExecutor(max_workers=20) as ex:
                futs = [ex.submit(_extend_1y, c, r) for c, r in matched_pass1]
                for f in as_completed(futs):
                    done_p2 += 1
                    if done_p2 % 15 == 0 or done_p2 == total_p2:
                        _fetch_status["progress"] = 80 + int((done_p2 / max(1, total_p2)) * 18)
                    try:
                        cand, series, fin = f.result()
                        if len(series) < 2:
                            continue
                        if cand["code"] == "005930":
                            samsung_rows = {b["date"]: b for b in series}
                        op_p = fin.get("opProfitEok")
                        stocks.append({
                            "code": cand["code"],
                            "name": cand["name"],
                            "market": cand["market"],
                            "type": cand["type"],
                            "sector": cand["sector"],
                            "group": cand["group"],
                            "revenueEok": fin.get("revenueEok"),
                            "revenueYear": fin.get("revenueYear"),
                            "opProfitEok": op_p,
                            "profit": True if op_p is None else (op_p >= 0),
                            "series": series,
                        })
                    except Exception:
                        continue

            # Ensure Samsung Electronics (005930) has full 240-day alignment
            if not samsung_rows or len(samsung_rows) < 120:
                samsung_rows = fetch_stock_pages("005930", page_list=[1, 2, 3, 4], page_size=60)
            sam_dates = sorted(samsung_rows.keys())
            last_sam = samsung_rows[sam_dates[0]]["close"] if sam_dates else 0
            samsung_aligned = []
            for d in dates:
                if d in samsung_rows:
                    last_sam = samsung_rows[d]["close"]
                samsung_aligned.append(last_sam)

            stocks.sort(key=lambda s: s["series"][-1]["tradingValue"] if s["series"] else 0, reverse=True)
            elapsed = round(time.time() - t0, 1)

            dataset = {
                "dates": dates,
                "kospi": kospi,
                "samsung": samsung_aligned,
                "hasSamsung": len(samsung_aligned) == len(dates) and last_sam > 0,
                "hasKospi": True,
                "isSnapshot": False,
                "isDemo": False,
                "isLive": True,
                "scannedTotal": total_universe,
                "scannedKospi": mkt_counts["KOSPI"],
                "scannedKosdaq": mkt_counts["KOSDAQ"],
                "scanWindowDays": 80,
                "scanElapsedSec": elapsed,
                "sourceName": f"코스피·코스닥 전종목({total_universe:,}개) 4개월 전수",
                "fetchedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "stocks": stocks,
            }

            with open(CACHE_FILE, "w", encoding="utf-8") as fp:
                json.dump(dataset, fp, ensure_ascii=False)

            _fetch_status = {
                "running": False,
                "progress": 100,
                "message": f"전수 스캔 완료 ({total_universe:,}종목 검사 → 후보 {len(stocks)}개 · {elapsed}초)",
                "lastError": None,
            }
            return dataset
        except Exception as e:
            _fetch_status = {"running": False, "progress": 0, "message": "수집 실패", "lastError": str(e)}
            raise


def fetch_single_stock_on_demand(code):
    code = re.sub(r"[^0-9A-Za-z]", "", str(code or "")).upper().zfill(6)
    if not re.match(r"^[0-9A-Z]{6}$", code):
        raise ValueError("6자리 종목코드를 입력하세요 (예: 267260 또는 0126Z0)")

    info = naver_get_json(f"/api/stock/{code}/basic")
    name = info.get("stockName") or code
    exch = (info.get("stockExchangeName") or "").upper()
    market = "KOSDAQ" if "KOSDAQ" in exch or "코스닥" in exch else "KOSPI"
    sec_type = infer_security_type(code, name, info.get("stockEndType", ""))
    rows = fetch_stock_pages(code, page_list=[1, 2, 3, 4], page_size=60)
    fin = fetch_annual_revenue_info(code)
    series = [rows[d] for d in sorted(rows.keys())]
    if len(series) < 2:
        raise ValueError(f"{code} ({name}) 일봉 데이터를 찾을 수 없습니다.")

    op_p = fin.get("opProfitEok")
    stock_obj = {
        "code": code,
        "name": name,
        "market": market,
        "type": sec_type,
        "sector": market,
        "group": "직접조회",
        "revenueEok": fin.get("revenueEok"),
        "revenueYear": fin.get("revenueYear"),
        "opProfitEok": op_p,
        "profit": True if op_p is None else (op_p >= 0),
        "series": series,
    }

    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, "r", encoding="utf-8") as fp:
            ds = json.load(fp)
        ds["stocks"] = [s for s in ds.get("stocks", []) if s["code"] != code]
        ds["stocks"].insert(0, stock_obj)
        with open(CACHE_FILE, "w", encoding="utf-8") as fp:
            json.dump(ds, fp, ensure_ascii=False)
    return stock_obj


def get_local_lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


class LiveRSHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=BASE_DIR, **kwargs)

    def _send_json(self, obj, status=200):
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/" or path == "/index.html":
            self.path = "/kospi_rs_3.html"
            return super().do_GET()

        if path == "/api/status":
            return self._send_json({
                **_fetch_status,
                "hasCache": os.path.exists(CACHE_FILE),
                "lanIp": get_local_lan_ip(),
                "port": DEFAULT_PORT,
            })

        if path == "/api/live-data":
            try:
                force = qs.get("refresh", ["0"])[0] == "1"
                if not force and os.path.exists(CACHE_FILE):
                    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
                        return self._send_json(json.load(fp))
                ds = collect_live_dataset()
                return self._send_json(ds)
            except Exception as e:
                return self._send_json({"error": str(e)}, status=500)

        if path == "/api/add-stock":
            code = qs.get("code", [""])[0]
            try:
                st = fetch_single_stock_on_demand(code)
                return self._send_json({"ok": True, "stock": st})
            except Exception as e:
                return self._send_json({"ok": False, "error": str(e)}, status=400)

        return super().do_GET()

    def log_message(self, format, *args):
        pass


def enrich_cached_revenues():
    """Fast-enrich existing cached stocks with confirmed annual revenue without re-scanning prices."""
    if not os.path.exists(CACHE_FILE):
        return collect_live_dataset()
    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
        ds = json.load(fp)
    stocks = ds.get("stocks", [])
    with ThreadPoolExecutor(max_workers=20) as ex:
        fut_map = {ex.submit(fetch_annual_revenue_info, st["code"]): st for st in stocks}
        for f in as_completed(fut_map):
            st = fut_map[f]
            try:
                fin = f.result()
                st["revenueEok"] = fin.get("revenueEok")
                st["revenueYear"] = fin.get("revenueYear")
                st["opProfitEok"] = fin.get("opProfitEok")
                if fin.get("opProfitEok") is not None:
                    st["profit"] = fin["opProfitEok"] >= 0
            except Exception:
                pass
    with open(CACHE_FILE, "w", encoding="utf-8") as fp:
        json.dump(ds, fp, ensure_ascii=False)
    return ds


def main():
    import sys
    if "--enrich-finance" in sys.argv:
        t0 = time.time()
        ds = enrich_cached_revenues()
        with_rev = sum(1 for s in ds["stocks"] if s.get("revenueEok") is not None)
        print(f"[OK] Enriched annual revenue for {with_rev}/{len(ds['stocks'])} stocks in {time.time()-t0:.1f}s")
        return
    if "--fetch-only" in sys.argv:
        ds = collect_live_dataset()
        print(
            f"[OK] Scanned {ds['scannedTotal']} stocks (KOSPI {ds['scannedKospi']}, KOSDAQ {ds['scannedKosdaq']}) "
            f"in {ds['scanElapsedSec']}s | Saved {len(ds['stocks'])} candidates | "
            f"Latest: {ds['dates'][-1]} | KOSPI: {ds['kospi'][-1]} | Samsung: {ds['samsung'][-1]:,}"
        )
        return

    port = DEFAULT_PORT
    lan_ip = get_local_lan_ip()
    print("=" * 68)
    print("  KOSPI RS 주도주 검색기 (코스피·코스닥 전종목 4개월 전수 스캔)")
    print("=" * 68)
    print(f"  [PC 접속 주소]      http://localhost:{port}")
    print(f"  [모바일 Wi-Fi 주소] http://{lan_ip}:{port}")
    print("  (종료하려면 이 창을 닫거나 Ctrl+C를 누르세요)")
    print("=" * 68)

    if not os.path.exists(CACHE_FILE):
        print("  초기 전 종목 4개월 전수 스캔 진행 중... (약 15~25초 소요)")
        try:
            ds = collect_live_dataset()
            print(f"  수집 완료! {ds['scannedTotal']:,}종목 스캔 ({ds['scanElapsedSec']}초) | 기준일: {ds['dates'][-1]}")
        except Exception as e:
            print(f"  초기 수집 경고: {e}")

    server = ThreadingHTTPServer(("0.0.0.0", port), LiveRSHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n서버를 종료합니다.")
        server.server_close()


if __name__ == "__main__":
    main()
