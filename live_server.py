#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
KOSPI RS 주도주 검색기 - 코스피·코스닥 전 종목 + 4개월(80거래일, 금일 포함) 무료 전수 스캔 서버
- 키움 API 키 불필요 / 비용 0원
- Pass 1: 코스피 + 코스닥 보통주 전 종목(약 2,350개) 최근 4개월(80~90거래일, 금일 포함) 전수 스캔
- Pass 2: 4개월 내 거래대금 1,000억 이상 장대양봉 출현 전 종목 + 삼성전자 + 코스피 240일(1년) 일봉 확장 수집
- 스레드별 HTTPS Keep-Alive 연결로 고속 전수 스캔 및 실시간 진행률(/api/status) 제공
"""

import html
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
SECTOR_CACHE_FILE = os.path.join(BASE_DIR, "sector_theme_cache.json")
YEARLY_CACHE_FILE = os.path.join(BASE_DIR, "yearly_candles_cache.json")
MONTHLY_CACHE_FILE = os.path.join(BASE_DIR, "monthly_candles_cache.json")
MONTHLY_CATALYST_CACHE_FILE = os.path.join(BASE_DIR, "monthly_catalyst_cache.json")
QUALITY_CACHE_FILE = os.path.join(BASE_DIR, "quality_finance_cache.json")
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
        "KODEX ", "TIGER ", "KBSTAR ", "RISE ", "ACE ", "SOL ", "HANARO ", "KOSEF ",
        "ARIRANG ", "PLUS ", "TIMEFOLIO ", "WOORI ", "FOCUS ", "TREX ", "KOACT ",
        "UNICORN ", "1Q ", "BNK ", "마이티 ", "파워 ", "히어로즈 ", "에셋플러스 ",
        "KIWOOM ", "TIME ", "WON ",
    )
    if et == "etf":
        return "ETF"
    if et != "stock" and ("ETF" in nm_up or any(nm_up.startswith(b) for b in etf_brands)):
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
    ohlc_by_date = {}
    for page in range(1, pages + 1):
        try:
            items = naver_get_json(f"/api/index/{symbol}/price?pageSize={page_size}&page={page}")
            if not isinstance(items, list) or not items:
                break
            for it in items:
                d = it.get("localTradedAt")
                c = parse_num(it.get("closePrice"))
                if d and c > 0:
                    o = parse_num(it.get("openPrice")) or c
                    h = parse_num(it.get("highPrice")) or max(o, c)
                    l = parse_num(it.get("lowPrice")) or min(o, c)
                    h = max(h, o, c)
                    l = min(l, o, c)
                    rows_by_date[d] = round(c, 2)
                    ohlc_by_date[d] = [round(o, 2), round(h, 2), round(l, 2), round(c, 2)]
        except Exception:
            break
    dates = sorted(rows_by_date.keys())
    return dates, [rows_by_date[d] for d in dates], [ohlc_by_date[d] for d in dates]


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


# =============================================================================
# 2-TIER PRACTICAL SECTOR & SUB-THEME ENGINE ([대표 섹터 · 세부 테마])
# =============================================================================
NOISE_THEME_KEYWORDS = (
    "신규상장", "수출 규제", "품절주", "액면분할", "무상증자", "재평가", "배당", "지주사",
    "기업인수목적", "스팩", "우선주", "밸류업", "코리아 밸류업", "갤럭시", "아이폰",
)


def clean_sub_theme_name(raw_theme):
    """Shorten verbose Naver theme names into crisp trading sub-tags (e.g. 'HBM(고대역폭메모리)' -> 'HBM')."""
    t = str(raw_theme or "").strip()
    replacements = {
        "HBM(고대역폭메모리)": "HBM",
        "CXL(컴퓨트익스프레스링크)": "CXL",
        "유리 기판": "유리기판",
        "온디바이스 AI": "온디바이스AI",
        "반도체 기판(FC-BGA/PCB/MLB 등)": "반도체기판",
        "반도체 재료/부품": "소재·부품",
        "반도체 장비": "전·후공정장비",
        "피지컬 AI/휴머노이드 로봇": "휴머노이드",
        "로봇(산업용/협동로봇 등)": "협동·산업로봇",
        "지능형로봇/인공지능(AI)": "지능형로봇",
        "스마트팩토리(스마트공장)": "스마트팩토리",
        "원자력발전": "SMR·원전",
        "원자력발전소 해체": "원전해체",
        "전력설비": "변압기·전력망",
        "전선": "초고압전선",
        "냉각시스템(액침냉각 등)": "액침냉각",
        "전력저장장치(ESS)": "ESS",
        "2차전지(전고체)": "전고체",
        "2차전지(소재/부품)": "양극재·소재",
        "2차전지(장비)": "전극·공정장비",
        "2차전지(나트륨이온)": "나트륨배터리",
        "2차전지(LFP/리튬인산철)": "LFP배터리",
        "방위산업/전쟁 및 테러": "K-방산",
        "우주항공산업(누리호/인공위성 등)": "우주항공·위성",
        "스페이스X(SpaceX)": "스페이스X",
        "드론(Drone)": "드론·UAM",
        "조선기자재": "조선기자재",
        "가상화폐(비트코인 등)": "비트코인·거래소",
        "두나무(Dunamu)": "두나무·가상자산",
        "스테이블코인": "스테이블코인",
        "STO(토큰증권 발행)": "토큰증권(STO)",
        "전자결제(전자화폐)": "전자결제",
        "지역화폐": "디지털화폐",
        "보안주(정보)": "정보보안",
        "양자암호/양자컴퓨팅": "양자암호",
        "광통신(광케이블/광섬유 등)": "광통신·AI네트워크",
        "5G(5세대 이동통신)": "5G·통신장비",
        "면역항암제": "면역항암",
        "비만치료제": "비만치료제",
        "유전자 치료제/분석": "유전자·세포치료",
        "mRNA(메신저 리보핵산)": "mRNA·백신",
        "의료AI": "의료AI",
        "미용기기": "미용의료기기",
        "화장품": "K-뷰티",
        "자율주행차": "자율주행",
        "전기차": "전기차부품",
        "음원/음반": "K-팝·엔터",
        "엔터테인먼트": "K-엔터",
        "영상콘텐츠": "OTT·영상",
        "모바일게임(스마트폰)": "모바일게임",
        "게임": "게임",
        "웹툰": "웹툰",
    }
    if t in replacements:
        return replacements[t]
    # Strip parenthetical suffixes if clean prefix exists
    short = re.sub(r"\([^)]*\)", "", t).strip()
    return short if len(short) >= 2 else t


def build_or_load_sector_theme_catalog(force_rebuild=False):
    """Build or load cached mapping: code -> {'industry': str, 'themes': [str, ...]} across all KRX stocks."""
    if not force_rebuild and os.path.exists(SECTOR_CACHE_FILE):
        try:
            age_hours = (time.time() - os.path.getmtime(SECTOR_CACHE_FILE)) / 3600.0
            if age_hours < 168:  # 7 days cache
                with open(SECTOR_CACHE_FILE, "r", encoding="utf-8") as fp:
                    cached = json.load(fp)
                if isinstance(cached, dict) and len(cached) > 1500:
                    return cached
        except Exception:
            pass

    catalog = {}  # code -> {"industry": "", "themes": []}

    # 1. Fetch all industry groups (~79)
    ind_groups = []
    try:
        d = naver_get_json("/api/stocks/industry?page=1&pageSize=100")
        ind_groups = d.get("groups") or []
    except Exception:
        pass

    def _fetch_group_members(kind, no, name, total_cnt):
        pages = max(1, math.ceil(int(total_cnt or 100) / 100))
        codes = []
        for p in range(1, pages + 1):
            try:
                res = naver_get_json(f"/api/stocks/{kind}/{no}?page={p}&pageSize=100")
                for st in res.get("stocks") or []:
                    c = str(st.get("itemCode") or "").strip().upper()
                    if c:
                        codes.append(c)
            except Exception:
                break
        return kind, name, codes

    # 2. Fetch all theme groups (~265)
    theme_groups = []
    for p in range(1, 5):
        try:
            d = naver_get_json(f"/api/stocks/theme?page={p}&pageSize=100")
            gs = d.get("groups") or []
            if not gs:
                break
            theme_groups.extend(gs)
            if len(gs) < 100:
                break
        except Exception:
            break

    tasks = []
    for g in ind_groups:
        tasks.append(("industry", g.get("no"), g.get("name"), g.get("totalCount", 100)))
    for g in theme_groups:
        tname = str(g.get("name") or "")
        if any(nk in tname for nk in NOISE_THEME_KEYWORDS):
            continue
        tasks.append(("theme", g.get("no"), tname, g.get("totalCount", 100)))

    with ThreadPoolExecutor(max_workers=24) as ex:
        futs = [ex.submit(_fetch_group_members, k, no, nm, tc) for k, no, nm, tc in tasks]
        for f in as_completed(futs):
            try:
                kind, name, codes = f.result()
                for c in codes:
                    entry = catalog.setdefault(c, {"industry": "", "themes": []})
                    if kind == "industry":
                        entry["industry"] = name
                    else:
                        if name not in entry["themes"]:
                            entry["themes"].append(name)
            except Exception:
                continue

    try:
        with open(SECTOR_CACHE_FILE, "w", encoding="utf-8") as fp:
            json.dump(catalog, fp, ensure_ascii=False)
    except Exception:
        pass
    return catalog


def classify_2tier_sector(code, name, industry="", themes=None):
    """
    Classify any Korean stock into:
      sectorMajor: 17 practical trading sectors (원전, 전력설비, 화장품, 자동차·부품, 가상자산·핀테크, 반도체 장비, 반도체, 로봇, 방산, 조선, 2차전지, 바이오, 웹툰·엔터, 소비재, AI·보안·통신, 건설·소재, 금융·지주)
      sectorSub: Crisp sub-theme (e.g. HBM, 휴머노이드, SMR·원전, 변압기·전력망, K-뷰티, 스테이블코인)
      label: "[sectorMajor · sectorSub]"
    """
    themes = themes or []
    ind = str(industry or "").strip()
    nm = str(name or "").strip()
    joined_themes = " | ".join(themes)
    all_text = f"{nm} | {ind} | {joined_themes}"

    def _pick_sub(preferred_keywords, fallback):
        for kw in preferred_keywords:
            for th in themes:
                if kw.lower() in th.lower():
                    return clean_sub_theme_name(th)
        if themes:
            return clean_sub_theme_name(themes[0])
        return fallback

    # 0. Major Core-Business Overrides (prevent side-themes like SpaceX / 자율주행 / AI from hijacking mega-caps!)
    if code in ("005930", "000660"):
        return "반도체", "HBM·메모리", "반도체 · HBM·메모리"
    if code == "402340":
        return "금융·지주·운송", "반도체·ICT지주", "금융·지주·운송 · 반도체·ICT지주"
    if code == "034730":
        return "금융·지주·운송", "지주사", "금융·지주·운송 · 지주사"
    if code in ("373220", "006400", "003670", "086520", "247540", "066970", "361610"):
        sub = _pick_sub(["전고체", "나트륨", "LFP", "리튬", "소재/부품", "장비", "ESS", "폐배터리"], "배터리·소재")
        return "2차전지", sub, f"2차전지 · {sub}"
    if code in ("035420", "035720"):
        sub = _pick_sub(["인공지능", "웹툰", "플랫폼", "클라우드"], "AI·플랫폼")
        return "웹툰·콘텐츠·엔터", sub, f"웹툰·콘텐츠·엔터 · {sub}"
    if code in ("017670", "030200", "032640"):
        sub = _pick_sub(["인공지능", "양자암호", "5G", "통신"], "통신·AI")
        return "AI·보안·통신", sub, f"AI·보안·통신 · {sub}"
    if code == "066570":
        sub = _pick_sub(["스마트홈", "가전", "냉각시스템", "자율주행"], "가전·전장")
        return "소비재", sub, f"소비재 · {sub}"
    if code == "047050":
        sub = _pick_sub(["자원개발", "LNG", "종합상사"], "종합상사·자원")
        return "건설·플랜트·소재", sub, f"건설·플랜트·소재 · {sub}"
    if code in ("064400", "018260"):
        sub = _pick_sub(["클라우드", "인공지능", "SI"], "AI·클라우드")
        return "AI·보안·통신", sub, f"AI·보안·통신 · {sub}"
    if ind in ("자동차", "자동차부품") or code in ("005380", "000270", "012330"):
        sub = _pick_sub(["자율주행", "휴머노이드", "로봇", "전기차", "수소차", "하이브리드"], "완성차·전장부품")
        return "자동차·부품", sub, f"자동차·부품 · {sub}"
    if ind == "반도체와반도체장비" or "반도체" in nm or code in ("042700", "036930", "403870", "058470", "009150"):
        is_fabless = any(th in ("시스템반도체", "뉴로모픽 반도체", "전력반도체") for th in themes) and not any(
            th in ("반도체 장비", "반도체 재료/부품", "반도체 기판(FC-BGA/PCB/MLB 등)") for th in themes
        )
        if is_fabless or any(k in nm for k in ("DB하이텍", "파두", "가온칩스", "에이직랜드", "오픈엣지", "칩스앤미디어", "텔레칩스", "제주반도체")):
            sub = _pick_sub(["HBM", "온디바이스", "CXL", "뉴로모픽", "전력반도체", "시스템반도체", "퓨리오사"], "시스템·팹리스")
            return "반도체", sub, f"반도체 · {sub}"
        sub = _pick_sub(["HBM", "유리 기판", "CXL", "반도체 기판", "반도체 장비", "반도체 재료/부품", "액침냉각", "MLCC"], "전·후공정 소부장")
        return "반도체 장비", sub, f"반도체 장비 · {sub}"

    # 1. 정보보안 · 양자암호 핵심주 (Check before 로봇/가상자산 so cybersecurity & PQC leaders stay unified!)
    _cyber_names = (
        "안랩", "지니언스", "엑스게이트", "라온시큐어", "한국정보인증", "한국전자인증", "아톤",
        "아이씨티케이", "한컴위드", "드림시큐리티", "휴네시온", "엔키화이트햇", "샌즈랩",
        "모니터랩", "윈스테크넷", "이글루", "파수", "소프트캠프", "케이사인", "시큐브", "시큐레터", "코위버", "우리넷", "우리로", "케이씨에스"
    )
    if any(k in nm for k in _cyber_names) or (
        any(th in ("보안주(정보)", "양자암호/양자컴퓨팅") for th in themes)
        and ind not in ("반도체와반도체장비", "무선통신서비스", "다각화된통신서비스", "은행", "증권", "자동차부품")
    ):
        sub = _pick_sub(["양자암호", "보안주", "딥페이크", "클라우드"], "정보보안")
        return "AI·보안·통신", sub, f"AI·보안·통신 · {sub}"

    # 2. 로봇 관련주 (Pure physical/industrial robotics ONLY — never hijack pure AI/IT/security via '지능형로봇/인공지능(AI)'!)
    _robot_names = (
        "로보", "로봇", "휴림", "뉴로메카", "티로보틱스", "유일로보틱스", "두산로보틱스", "레인보우",
        "에스피지", "에스비비테크", "고영", "클로봇", "에이엘로봇", "코스모로보틱스", "빅웨이브로보틱스", "앤로보틱스"
    )
    _has_real_robot_theme = any(th in ("로봇(산업용/협동로봇 등)", "피지컬 AI/휴머노이드 로봇") for th in themes)
    if any(k in nm for k in _robot_names) or (
        _has_real_robot_theme
        and ind not in ("자동차", "전자제품", "반도체와반도체장비", "조선", "우주항공과국방", "통신장비", "소프트웨어", "IT서비스", "방송과엔터테인먼트", "광고")
    ):
        sub = _pick_sub(["휴머노이드", "피지컬", "로봇(산업용", "스마트팩토리"], "협동·산업로봇")
        return "로봇", sub, f"로봇 · {sub}"

    # 3. 화장품 관련주 (Separated from 소비재!)
    if ind == "화장품" or any(k in nm for k in ("코스맥스", "한국콜마", "에이피알", "실리콘투", "아모레", "토니모리", "마녀공장", "브이티", "클리오", "코스메카", "파마리서치", "클래시스")):
        sub = _pick_sub(["미용기기", "화장품", "면세점"], "K-뷰티·ODM")
        return "화장품", sub, f"화장품 · {sub}"

    # 4. 가상자산 · 핀테크 관련주
    if any(k in joined_themes for k in ("가상화폐", "두나무", "스테이블코인", "STO(토큰증권", "블록체인", "전자결제")) or any(
        k in nm for k in ("우리기술투자", "한화투자증권", "다날", "갤럭시아머니트리", "핑거", "헥토파이낸셜", "카카오페이", "한국정보통신", "NHN KCP", "KG이니시스")
    ):
        if ind in ("창업투자", "증권", "IT서비스", "소프트웨어", "기타금융", "상업서비스와공급품") or any(k in nm for k in ("다날", "핑거", "헥토", "페이", "한국정보통신", "이니시스")):
            sub = _pick_sub(["전자결제", "스테이블코인", "두나무", "가상화폐", "STO", "지역화폐"], "가상자산·결제")
            return "가상자산·핀테크", sub, f"가상자산·핀테크 · {sub}"

    # 5. 원전 관련주 (Separated from 전력설비!)
    if any(k in nm for k in ("두산에너빌리티", "한전기술", "한전KPS", "보성파워텍", "우진", "비에이치아이", "오르비텍", "우리기술")) or (
        any("원자력" in th or "원전" in th or "핵융합" in th for th in themes)
        and ind in ("기계", "전기장비", "건설", "에너지장비및서비스", "전기유틸리티")
        and not any(k in nm for k in ("일렉트릭", "대한전선", "LS ", "효성중공업", "제룡전기", "산일전기", "일진전기"))
    ):
        sub = _pick_sub(["원자력발전", "핵융합", "가스터빈"], "SMR·원전주기")
        if code == "034020":
            sub = "SMR·대형원전"
        return "원전", sub, f"원전 · {sub}"

    # 6. 전력설비 관련주 (변압기·전선·배전·액침냉각)
    if any(k in nm for k in ("일렉트릭", "대한전선", "효성중공업", "제룡전기", "산일전기", "일진전기", "가온전선", "LS에코에너지", "대원전선", "피앤씨테크")) or (
        ind == "전기장비" or any(th in ("전력설비", "전선") for th in themes)
    ):
        if "2차전지" not in joined_themes or any(th in ("전력설비", "전선") for th in themes):
            sub = _pick_sub(["전선", "전력설비", "액침냉각", "ESS", "초전도체"], "변압기·전력망")
            return "전력설비", sub, f"전력설비 · {sub}"

    # 7. 조선 관련주
    if ind == "조선" or any("조선" in th for th in themes) or any(k in nm for k in ("조선", "한화오션", "삼성중공업", "HD현대중공업", "HD현대미포", "한화엔진", "성광벤드", "태광")):
        sub = _pick_sub(["조선기자재", "LNG", "해운"], "대형조선·선박" if ind == "조선" else "조선기자재")
        return "조선", sub, f"조선 · {sub}"

    # 8. 방산 · 우주항공 관련주 (Do not let SpaceX equity investment hijack 증권/창업투자/전기제품!)
    if ind == "우주항공과국방" or any(
        k in nm for k in ("한화에어로", "현대로템", "LIG넥스원", "한국항공우주", "한화시스템", "풍산", "쎄트렉아이", "컨텍", "이노스페이스", "루미르", "AP위성", "스피어")
    ) or (
        any(k in joined_themes for k in ("방위산업", "우주항공산업", "스페이스X"))
        and ind not in ("증권", "창업투자", "은행", "기타금융", "전기제품", "항공사", "통신장비")
    ):
        sub = _pick_sub(["스페이스X", "우주항공", "방위산업", "드론"], "K-방산·우주")
        return "방산·우주항공", sub, f"방산·우주항공 · {sub}"

    # 9. 반도체 vs 반도체 장비·소부장 (Strict separation!)
    if ind in ("반도체와반도체장비", "디스플레이장비및부품", "전자장비와기기") or any("반도체" in th or "HBM" in th or "CXL" in th or "유리 기판" in th for th in themes):
        is_fabless_or_chip = any(th in ("시스템반도체", "뉴로모픽 반도체", "전력반도체") for th in themes) and not any(
            th in ("반도체 장비", "반도체 재료/부품", "반도체 기판(FC-BGA/PCB/MLB 등)") for th in themes
        )
        if is_fabless_or_chip or any(k in nm for k in ("DB하이텍", "파두", "가온칩스", "에이직랜드", "오픈엣지", "칩스앤미디어", "텔레칩스", "제주반도체", "네패스")):
            sub = _pick_sub(["HBM", "온디바이스", "CXL", "뉴로모픽", "전력반도체", "시스템반도체", "퓨리오사"], "시스템·팹리스")
            return "반도체", sub, f"반도체 · {sub}"
        if any(th in ("반도체 장비", "반도체 재료/부품", "반도체 기판(FC-BGA/PCB/MLB 등)", "유리 기판", "HBM(고대역폭메모리)") for th in themes) or ind == "반도체와반도체장비":
            sub = _pick_sub(["HBM", "유리 기판", "CXL", "반도체 기판", "반도체 장비", "반도체 재료/부품", "액침냉각", "MLCC"], "전·후공정 소부장")
            return "반도체 장비", sub, f"반도체 장비 · {sub}"

    # 10. 2차전지 관련주
    if any("2차전지" in th or th in ("리튬", "폐배터리", "전기차 화재 방지(배터리 열폭주 등)") for th in themes) or any(
        k in nm for k in ("에코프로", "엘앤에프", "포스코퓨처엠", "삼성SDI", "LG에너지솔루션", "엔켐", "코스모신소재", "레이크머티리얼즈", "피엔티", "씨아이에스")
    ):
        sub = _pick_sub(["전고체", "나트륨", "LFP", "리튬", "소재/부품", "장비", "ESS", "폐배터리"], "배터리·소재")
        return "2차전지", sub, f"2차전지 · {sub}"

    # 11. 바이오 · 제약 관련주
    if ind in ("제약", "생물공학", "생명과학도구및서비스", "건강관리장비와용품", "건강관리기술", "건강관리업체및서비스") or any(
        k in joined_themes for k in ("면역항암제", "비만치료제", "유전자", "줄기세포", "mRNA", "오가노이드", "의료AI", "치매", "바이오시밀러")
    ) or any(k in nm for k in ("바이오", "제약", "약품", "테라퓨틱스", "파마", "셀트리온", "알테오젠", "리가켐", "펩트론", "삼천당", "에이비엘", "보로노이")):
        sub = _pick_sub(["비만치료제", "면역항암제", "유전자", "오가노이드", "의료AI", "mRNA", "줄기세포", "치매"], ind if ind else "신약·바이오")
        return "바이오·제약", sub, f"바이오·제약 · {sub}"

    # 12. 자동차 · 부품 관련주 (Avoid hijacking IT/SW/telecom/trading companies via 자율주행차 theme!)
    if ind in ("자동차", "자동차부품") or (
        any(th in ("자율주행차", "리비안(RIVIAN)") for th in themes)
        and ind not in ("양방향미디어와서비스", "무선통신서비스", "다각화된통신서비스", "전자제품", "무역회사와판매업체", "소프트웨어", "IT서비스", "복합기업", "통신장비")
    ):
        sub = _pick_sub(["자율주행", "전기차", "수소차", "하이브리드"], "완성차·부품")
        return "자동차·부품", sub, f"자동차·부품 · {sub}"

    # 13. AI · 보안 · 통신 관련주 (Check before 웹툰·엔터 for pure IT/SW/AI/telecom!)
    if ind in ("소프트웨어", "IT서비스", "통신장비", "무선통신서비스", "다각화된통신서비스", "핸드셋", "컴퓨터와주변기기") or any(
        k in joined_themes for k in ("보안주", "양자암호", "광통신", "5G", "인공지능", "클라우드", "딥페이크")
    ) or any(k in nm for k in ("엘리스", "래블업", "대한광통신", "이스트소프트", "폴라리스", "마음AI", "솔트룩스", "오픈베이스", "유비쿼스")):
        sub = _pick_sub(["양자암호", "보안주", "광통신", "5G", "온디바이스", "인공지능", "클라우드"], ind if ind else "AI·SW·통신")
        return "AI·보안·통신", sub, f"AI·보안·통신 · {sub}"

    # 14. 웹툰 · 콘텐츠 · 엔터 관련주
    if ind in ("방송과엔터테인먼트", "게임엔터테인먼트", "양방향미디어와서비스", "광고", "출판") or any(
        k in joined_themes for k in ("웹툰", "음원/음반", "엔터테인먼트", "영상콘텐츠", "게임", "캐릭터")
    ) or any(k in nm for k in ("하이브", "에스엠", "JYP", "와이지", "스튜디오드래곤", "미스터블루", "와이랩", "엔씨소프트", "크래프톤", "펄어비스", "넷마블", "시프트업", "카카오", "NAVER")):
        sub = _pick_sub(["웹툰", "음원/음반", "엔터테인먼트", "게임", "영상콘텐츠", "플랫폼"], ind if ind else "콘텐츠·미디어")
        return "웹툰·콘텐츠·엔터", sub, f"웹툰·콘텐츠·엔터 · {sub}"

    # 14. 소비재 관련주 (음식료, 유통, 의류, 레저/여행, 가전)
    if ind in ("식품", "음료", "담배", "식품과기본식료품소매", "백화점과일반상점", "전문소매", "인터넷과카탈로그소매", "섬유,의류,신발,호화품", "호텔,레스토랑,레저", "가정용품", "가정용기기와용품", "레저용장비와제품", "전자제품", "교육서비스"):
        sub = _pick_sub(["음식료", "라면", "K-푸드", "카지노", "여행", "면세점", "패션", "의류"], ind)
        return "소비재", sub, f"소비재 · {sub}"

    # 15. 건설 · 플랜트 · 소재 관련주
    if ind in ("건설", "건축자재", "건축제품", "철강", "비철금속", "화학", "석유와가스", "에너지장비및서비스", "기계", "종이와목재", "포장재", "전기유틸리티", "가스유틸리티"):
        sub = _pick_sub(["재건", "우크라이나", "태양광", "풍력", "수소", "희토류", "구리", "귀금속", "석유", "LNG"], ind if ind else "산업재·소재")
        return "건설·플랜트·소재", sub, f"건설·플랜트·소재 · {sub}"

    # 16. 금융 · 지주 · 운송
    if ind in ("은행", "증권", "생명보험", "손해보험", "카드", "창업투자", "기타금융", "복합기업", "항공사", "해운사", "항공화물운송과물류", "도로와철도운송", "운송인프라"):
        sub = _pick_sub(["증권", "은행", "보험", "창투", "항공", "해운", "물류"], ind if ind else "금융·지주·운송")
        return "금융·지주·운송", sub, f"금융·지주·운송 · {sub}"

    sub = _pick_sub([], ind if ind else "일반주")
    return "기타 주도주", sub, f"기타 주도주 · {sub}"


def fetch_all_market_common_stocks(include_etfs=False):
    """Fetch 100% of listed KOSPI and KOSDAQ COMMON stocks (and optionally 100% of domestic ETFs)."""
    markets = ["KOSPI", "KOSDAQ"]
    all_stocks = {}
    all_etfs = {}
    counts = {"KOSPI": 0, "KOSDAQ": 0, "ETF": 0}

    # First check totalCount per market
    page_tasks = []
    for mkt in markets:
        meta = naver_get_json(f"/api/stocks/marketValue/{mkt}?page=1&pageSize=100")
        total_cnt = int(meta.get("totalCount") or 0)
        total_pages = max(1, math.ceil(total_cnt / 100))
        _ingest_market_items(mkt, meta.get("stocks", []), all_stocks, all_etfs if include_etfs else None)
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
                _ingest_market_items(mkt, items, all_stocks, all_etfs if include_etfs else None)
            except Exception:
                continue

    for st in all_stocks.values():
        counts[st["market"]] = counts.get(st["market"], 0) + 1
    counts["ETF"] = len(all_etfs)

    if include_etfs:
        return list(all_stocks.values()), list(all_etfs.values()), counts
    return list(all_stocks.values()), counts


def _ingest_market_items(mkt, items, target_dict, etf_dict=None):
    for it in items:
        code = str(it.get("itemCode") or "").strip().upper()
        name = str(it.get("stockName") or "").strip()
        # Accept both classic 6-digit codes (005930) AND new KRX alphanumeric codes (0126Z0, 0008S0, etc.)!
        if not re.match(r"^[0-9A-Z]{6}$", code) or not name:
            continue
        end_type = str(it.get("stockEndType") or "").lower()
        tv_million = parse_num(it.get("accumulatedTradingValue"))
        tv_eok = round(tv_million / 100.0, 1) if tv_million > 0 else 0.0
        today_close = int(round(parse_num(it.get("closePrice"))))

        if end_type == "etf":
            if etf_dict is not None:
                etf_dict[code] = {
                    "code": code,
                    "name": name,
                    "market": "ETF",
                    "type": "ETF",
                    "sector": "ETF",
                    "group": "ETF",
                    "profit": True,
                    "todayTvEok": tv_eok,
                    "todayClose": today_close,
                }
            continue

        if end_type and end_type != "stock":
            continue
        sec_type = infer_security_type(code, name, end_type)
        if sec_type != "COMMON" and code != "005930":
            continue
        target_dict[code] = {
            "code": code,
            "name": name,
            "market": mkt,
            "type": sec_type,
            "sector": mkt,
            "group": mkt,
            "profit": True,
            "todayTvEok": tv_eok,
            "todayClose": today_close,
        }


PARKING_BOND_ETF_KEYWORDS = (
    "CD금리", "CD1년", "KOFR", "머니마켓", "단기채", "단기자금", "전단채", "파킹",
    "국고채", "종합채권", "회사채", "국채", "금융채", "채권", "SOFR", "머니플러스", "초단기", "금리액티브",
)


def classify_etf_2tier(name):
    """Classify domestic listed ETFs into clean [ETF · 세부 테마] 2-tier labels & detect parking/bond ETFs."""
    nm = str(name or "").strip()
    nm_up = nm.upper()
    is_parking = any(k in nm_up for k in PARKING_BOND_ETF_KEYWORDS) or bool(
        re.search(r"\b\d{2}-\d{2}\b", nm)  # Maturity-match bond ETFs (e.g. 27-12 회사채)
    )
    if is_parking:
        return "ETF(금리·채권)", "금리·채권파킹", "ETF · 금리·채권파킹", True
    if any(k in nm_up for k in ("원유", "WTI", "구리", "금선물", "골드", "은선물", "원자재", "농산물", "천연가스")):
        return "ETF(원자재)", "원유·금·원자재", "ETF · 원유·금·원자재", False
    if any(k in nm_up for k in ("반도체", "AI", "인공지능", "로봇", "휴머노이드", "테크", "빅테크", "소프트웨어", "사이버보안", "양자")):
        return "ETF(AI·반도체)", "AI·반도체·테크", "ETF · AI·반도체·테크", False
    if any(k in nm_up for k in ("바이오", "헬스케어", "의약품", "비만", "일라이릴리", "의료")):
        return "ETF(바이오·헬스)", "바이오·헬스케어", "ETF · 바이오·헬스케어", False
    if any(k in nm_up for k in ("방산", "우주", "조선", "원자력", "원전", "전력", "변압기")):
        return "ETF(방산·전력·조선)", "방산·원전·조선", "ETF · 방산·원전·조선", False
    if any(k in nm_up for k in ("2차전지", "배터리", "전기차", "자율주행", "모빌리티")):
        return "ETF(2차전지·모빌리티)", "2차전지·전기차", "ETF · 2차전지·전기차", False
    if any(k in nm_up for k in ("배당", "커버드콜", "고배당", "리츠", "인프라", "밸류업", "주주환원")):
        return "ETF(배당·인컴)", "배당·커버드콜", "ETF · 배당·커버드콜", False
    if any(k in nm_up for k in ("인버스", "선물인버스")):
        return "ETF(인버스)", "인버스·헤지", "ETF · 인버스·헤지", False
    if any(k in nm_up for k in ("미국", "S&P", "나스닥", "필라델피아", "글로벌", "차이나", "인도", "일본", "유럽")):
        return "ETF(해외지수)", "미국·글로벌지수", "ETF · 미국·글로벌지수", False
    return "ETF(국내지수·테마)", "국내지수·섹터", "ETF · 국내지수·섹터", False


# =============================================================================
# YEARLY BREAKOUT & LONG-TERM 10-MA SCANNER ENGINE (별도 연봉 포착종목 엔진)
# =============================================================================
def fetch_yearly_candles(code, retries=2):
    """Fetch Kiwoom-identical adjusted yearly OHLCV candles from Naver mobile chart API."""
    data = naver_get_json(f"/api/chart/domestic/item/{code}?periodType=yearCandle", retries=retries)
    pis = data.get("priceInfos") if isinstance(data, dict) else None
    if not isinstance(pis, list):
        return []
    bars = []
    for p in pis:
        ld = str(p.get("localDate") or "")
        if len(ld) < 4:
            continue
        yr = int(ld[:4])
        o = int(round(parse_num(p.get("openPrice"))))
        h = int(round(parse_num(p.get("highPrice"))))
        l = int(round(parse_num(p.get("lowPrice"))))
        c = int(round(parse_num(p.get("closePrice"))))
        v = int(round(parse_num(p.get("accumulatedTradingVolume"))))
        if c <= 0 or o <= 0:
            continue
        h = max(h, o, c)
        l = min(l, o, c) if l > 0 else min(o, c)
        bars.append([yr, o, h, l, c, v])
    bars.sort(key=lambda x: x[0])
    return bars


def evaluate_yearly_bars(bars):
    """
    Evaluate yearly candle series [[year, open, high, low, close, volume], ...]:
      - Common: Current year candle is bullish (양봉: close > open)
      - Cond A (5년 전고점 몸통 돌파): Current close > max high (tail included) of prior up-to-5 years,
        plus upperWickPct / dropFromHighPct metrics so upper-wick stocks are cleanly excluded.
      - Cond B (장기 10 이동평균선 돌파): Consecutive 3+ prior years with close <= yearly MA10,
        and current year bullish close > yearly MA10.
    """
    if not bars or len(bars) < 2:
        return None
    cur = bars[-1]
    yr, o, h, l, c, v = cur
    is_yangbong = c > o and o > 0
    if not is_yangbong:
        return None

    rng = max(1, h - l)
    upper_wick_pct = round(((h - c) / rng) * 100.0, 1)
    drop_from_high_pct = round(((h - c) / h) * 100.0, 1) if h > 0 else 0.0
    body_gain_pct = round(((c - o) / o) * 100.0, 1)
    prev_close = bars[-2][4]
    yoy_gain_pct = round(((c - prev_close) / prev_close) * 100.0, 1) if prev_close > 0 else body_gain_pct

    # Prior up-to-5 completed yearly candles (bars[-6:-1])
    prev5 = bars[-6:-1]
    prev5_high = max(b[2] for b in prev5) if prev5 else 0
    prev5_body_high = max(max(b[1], b[4]) for b in prev5) if prev5 else 0
    cond_a_base = bool(prev5 and c > prev5_high)
    breakout_above_prev5_pct = round(((c - prev5_high) / prev5_high) * 100.0, 1) if prev5_high > 0 else 0.0

    # Yearly Simple Moving Averages (종가 단순 5, 10)
    closes = [b[4] for b in bars]
    n = len(closes)
    ma5 = round(sum(closes[-5:]) / 5.0) if n >= 5 else None
    ma10 = round(sum(closes[-10:]) / 10.0) if n >= 10 else None

    below_ma10_years = 0
    if n >= 13:
        for idx in range(n - 2, 8, -1):
            m10_i = sum(closes[idx - 9 : idx + 1]) / 10.0
            if closes[idx] <= m10_i:
                below_ma10_years += 1
            else:
                break

    cond_b = bool(ma10 is not None and below_ma10_years >= 3 and c > ma10)
    above_ma10_pct = round(((c - ma10) / ma10) * 100.0, 1) if ma10 and ma10 > 0 else None

    prev_vols = [b[5] for b in prev5 if b[5] > 0]
    avg_vol_5y = (sum(prev_vols) / len(prev_vols)) if prev_vols else v
    vol_ratio_pct = round((v / avg_vol_5y) * 100.0, 1) if avg_vol_5y > 0 else 100.0

    if not cond_a_base and not cond_b:
        return None

    return {
        "year": yr,
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "volume": v,
        "bodyGainPct": body_gain_pct,
        "yoyGainPct": yoy_gain_pct,
        "upperWickPct": upper_wick_pct,
        "dropFromHighPct": drop_from_high_pct,
        "prev5High": prev5_high,
        "prev5BodyHigh": prev5_body_high,
        "prev5Count": len(prev5),
        "breakoutPct": breakout_above_prev5_pct,
        "ma5": ma5,
        "ma10": ma10,
        "aboveMa10Pct": above_ma10_pct,
        "belowMa10Years": below_ma10_years,
        "volRatioPct": vol_ratio_pct,
        "condABase": cond_a_base,
        "condB": cond_b,
        "listedYears": n,
        "bars": bars[-16:],  # Keep last 16 yearly candles for crisp Kiwoom-style chart + MA5/MA10 lines!
        "allClosesForMa": closes[-25:],  # Keep up to 25 closes so MA10 can be plotted from bar 0 of the 16-bar chart!
    }


def evaluate_yearly_pullback_bars(bars):
    """
    Evaluate 2025 (prior completed year) Yearly Breakout -> 2026 (current year) Blue-Candle Pullback:
      1. Prior year candle (bars[-2], e.g. 2025) satisfied evaluate_yearly_bars(bars[:-1]) (Cond A or Cond B).
      2. Current year candle (bars[-1], e.g. 2026) is a blue bearish candle (음봉: cur_close < cur_open).
      3. No support-break exclusion filter (shows 100% of pullback stocks without omission).
    """
    if not bars or len(bars) < 3:
        return None
    cur = bars[-1]
    prev = bars[-2]
    yr, o, h, l, c, v = cur
    prev_yr, po, ph, pl, pc, pv = prev

    # Current year MUST be a blue bearish candle (파란 음봉: 현재가 < 올해 시가)
    if c >= o or o <= 0 or c <= 0:
        return None

    # Prior year (e.g. 2025) MUST have been a Yearly Breakout candidate!
    ev_prev = evaluate_yearly_bars(bars[:-1])
    if not ev_prev:
        return None

    closes = [b[4] for b in bars]
    n = len(closes)
    cur_ma5 = round(sum(closes[-5:]) / 5.0) if n >= 5 else None
    cur_ma10 = round(sum(closes[-10:]) / 10.0) if n >= 10 else None

    pullback_body_pct = round(((c - o) / o) * 100.0, 1)  # negative %, e.g. -29.5%
    drop_from_cur_high_pct = round(((h - c) / max(1, h)) * 100.0, 1)
    vol_vs_prev_pct = round((v / max(1, pv)) * 100.0, 1)  # e.g. 30.9% or 47.5% of 2025 volume!
    prev_mid_price = round((po + pc) / 2.0)

    return {
        "year": yr,
        "prevYear": prev_yr,
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "volume": v,
        "pullbackPct": pullback_body_pct,
        "bodyGainPct": ev_prev["bodyGainPct"],      # 2025 breakout yangbong gain %
        "prevOpen": po,
        "prevHigh": ph,
        "prevLow": pl,
        "prevClose": pc,
        "prevMidPrice": prev_mid_price,
        "upperWickPct": ev_prev["upperWickPct"],    # 2025 breakout bar's upper wick % (used for 🅰 filter)
        "dropFromHighPct": drop_from_cur_high_pct,
        "prev5High": ev_prev["prev5High"],          # 5-year high broken in 2025 (blue line)
        "prev5BodyHigh": ev_prev["prev5BodyHigh"],
        "prev5Count": ev_prev["prev5Count"],
        "breakoutPct": ev_prev["breakoutPct"],
        "ma5": cur_ma5,
        "ma10": cur_ma10,
        "prevMa10": ev_prev["ma10"],
        "aboveMa10Pct": round(((c - cur_ma10) / cur_ma10) * 100.0, 1) if cur_ma10 and cur_ma10 > 0 else None,
        "belowMa10Years": ev_prev["belowMa10Years"],
        "volRatioPct": vol_vs_prev_pct,             # Current year volume vs 2025 breakout volume (%)
        "condABase": ev_prev["condABase"],
        "condB": ev_prev["condB"],
        "listedYears": n,
        "bars": bars[-16:],
        "allClosesForMa": closes[-25:],
        "isPullbackItem": True,
    }


def collect_yearly_breakout_stocks(all_common, sector_catalog, latest_date="", force_rebuild=False, status_cb=None, all_etfs=None):
    """
    Scan 100% of domestic common stocks (2,570+) AND 100% of domestic listed ETFs (1,191+)
    for Yearly Breakout (Cond A & Cond B).
    Uses a 7-day full historical cache + real-time candidate refresh + Zero-Drop retry pass
    so daily updates are fast and 0 stocks/ETFs are ever dropped due to transient rate limits.
    """
    all_etfs = all_etfs or []
    combined_universe = list(all_common) + list(all_etfs)
    cur_year = int(latest_date[:4]) if latest_date and len(latest_date) >= 4 else datetime.now().year
    cache_items = {}
    need_full = force_rebuild

    if not force_rebuild and os.path.exists(YEARLY_CACHE_FILE):
        try:
            with open(YEARLY_CACHE_FILE, "r", encoding="utf-8") as fp:
                raw_cache = json.load(fp)
            if isinstance(raw_cache, dict) and isinstance(raw_cache.get("items"), dict):
                cache_items = raw_cache["items"]
            # Use internal updatedAt timestamp (immune to GitHub Actions cache restore mtime reset!)
            age_hours = (time.time() - os.path.getmtime(YEARLY_CACHE_FILE)) / 3600.0
            ts_str = raw_cache.get("fullBuiltAt") or raw_cache.get("updatedAt")
            if isinstance(ts_str, str) and len(ts_str) >= 19:
                try:
                    dt_cached = datetime.strptime(ts_str[:19], "%Y-%m-%d %H:%M:%S")
                    age_hours = max(0.0, (datetime.now() - dt_cached).total_seconds() / 3600.0)
                except Exception:
                    pass
            if age_hours >= 168 or len(cache_items) < int(len(combined_universe) * 0.90):
                need_full = True
        except Exception:
            need_full = True
    else:
        need_full = True

    def _needs_daily_yearly_refresh(cand, bars):
        if not bars or len(bars) < 2:
            return True
        last = bars[-1]
        if last[0] != cur_year:
            return True
        tc = cand.get("todayClose") or last[4]
        if tc <= 0:
            return False
        # 1. Always refresh any stock currently in Breakout or Pullback list (so reversals/exits update immediately!)
        if evaluate_yearly_bars(bars) is not None or evaluate_yearly_pullback_bars(bars) is not None:
            return True
        # 2. Large move since cached close (e.g. >= 15% jump/drop)
        if last[4] > 0 and abs(tc - last[4]) / last[4] >= 0.15:
            return True
        # 3. Prior-year breakout candidate near/below current year open (potential new pullback entry)
        if len(bars) >= 3 and tc < last[1] * 1.03 and evaluate_yearly_bars(bars[:-1]) is not None:
            return True
        # 4. Potential new breakout candidate near 5-year high or 10-year MA
        if tc >= last[1] * 0.95:
            prev5 = bars[-6:-1]
            prev5_body_h = max(max(b[1], b[4]) for b in prev5) if prev5 else 0
            near_a = prev5_body_h > 0 and tc >= prev5_body_h * 0.90
            near_b = False
            if len(bars) >= 13:
                prev9_sum = sum(b[4] for b in bars[-10:-1])
                near_b = tc >= (prev9_sum / 10.5)
            if near_a or near_b:
                return True
        return False

    to_fetch = []
    if force_rebuild:
        to_fetch = list(combined_universe)
    else:
        for cand in combined_universe:
            bars = cache_items.get(cand["code"])
            if need_full and (not bars or len(bars) < 2):
                to_fetch.append(cand)
            elif _needs_daily_yearly_refresh(cand, bars):
                to_fetch.append(cand)

    total_f = len(to_fetch)
    if total_f > 0:
        done_f = 0
        failed_cands = []
        with ThreadPoolExecutor(max_workers=24) as ex:
            fut_map = {ex.submit(fetch_yearly_candles, c["code"], 2): c for c in to_fetch}
            for f in as_completed(fut_map):
                done_f += 1
                if status_cb and (done_f % 80 == 0 or done_f == total_f):
                    status_cb(done_f, total_f)
                cand = fut_map[f]
                try:
                    bars = f.result()
                    if bars:
                        cache_items[cand["code"]] = bars
                    else:
                        failed_cands.append(cand)
                except Exception:
                    failed_cands.append(cand)

        # Zero-Drop Retry Pass: Gently retry any rate-limited items with lower concurrency so 0 items drop!
        if failed_cands:
            time.sleep(0.5)
            with ThreadPoolExecutor(max_workers=8) as ex:
                fut_map2 = {ex.submit(fetch_yearly_candles, c["code"], 3): c for c in failed_cands}
                for f in as_completed(fut_map2):
                    cand = fut_map2[f]
                    try:
                        bars = f.result()
                        if bars:
                            cache_items[cand["code"]] = bars
                    except Exception:
                        continue

        try:
            with open(YEARLY_CACHE_FILE, "w", encoding="utf-8") as fp:
                json.dump(
                    {"updatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "items": cache_items},
                    fp,
                    ensure_ascii=False,
                )
        except Exception:
            pass

    yearly_archive = []
    min_archive_year = 2021
    for cand in combined_universe:
        code = cand["code"]
        is_etf = cand.get("type") == "ETF"
        if not is_etf and code == "005930" and cand.get("type") != "COMMON":
            continue
        bars = cache_items.get(code)
        if not bars or len(bars) < 2:
            continue

        yr_to_idx = {b[0]: idx for idx, b in enumerate(bars)}
        qualified_any_year = False
        for y in range(min_archive_year, cur_year + 1):
            idx = yr_to_idx.get(y)
            if idx is None or idx < 1:
                continue
            sub_bars = bars[: idx + 1]
            if evaluate_yearly_bars(sub_bars) is not None or evaluate_yearly_pullback_bars(sub_bars) is not None:
                qualified_any_year = True
                break

        if not qualified_any_year:
            continue

        if is_etf:
            s_major, s_sub, s_label, is_parking = classify_etf_2tier(cand["name"])
            themes = [s_sub]
        else:
            cat_info = sector_catalog.get(code, {})
            s_major, s_sub, s_label = classify_2tier_sector(
                code, cand["name"], cat_info.get("industry", ""), cat_info.get("themes", [])
            )
            themes = (cat_info.get("themes") or [])[:3]
            is_parking = False

        entry = {
            "code": code,
            "name": cand["name"],
            "market": cand["market"],
            "type": cand["type"],
            "sector": s_label,
            "sectorMajor": s_major,
            "themes": themes,
            "listedYears": len(bars),
            "bars": [b for b in bars if b[0] >= 2005],
        }
        if is_parking:
            entry["isParkingEtf"] = True
        yearly_archive.append(entry)

    return yearly_archive, min_archive_year, cur_year


def fetch_monthly_candles(code, retries=2):
    """Fetch full monthly candle history from Naver: returns sorted list of [ymInt, o, h, l, c, vol, tvEok]."""
    data = naver_get_json(f"/api/chart/domestic/item/{code}?periodType=monthCandle", retries=retries)
    infos = data.get("priceInfos") if isinstance(data, dict) else None
    if not isinstance(infos, list) or not infos:
        return []
    by_ym = {}
    for it in infos:
        ld = str(it.get("localDate") or "").strip()
        if len(ld) < 6 or not ld[:6].isdigit():
            continue
        ym = int(ld[:6])
        c = int(round(parse_num(it.get("closePrice"))))
        if c <= 0:
            continue
        o = int(round(parse_num(it.get("openPrice")))) or c
        h = int(round(parse_num(it.get("highPrice")))) or max(o, c)
        l = int(round(parse_num(it.get("lowPrice")))) or min(o, c)
        h = max(h, o, c)
        l = min(l, o, c)
        vol = int(round(parse_num(it.get("accumulatedTradingVolume"))))
        typ = (o + h + l + c * 2.0) / 5.0
        tv_eok = round((vol * typ) / 1e8, 1)
        by_ym[ym] = [ym, o, h, l, c, vol, tv_eok]
    return [by_ym[k] for k in sorted(by_ym.keys())]


def _monthly_ma20_at(closes, idx):
    if idx < 19 or idx >= len(closes):
        return None
    return sum(closes[idx - 19 : idx + 1]) / 20.0


def eval_monthly_20ma_breakout_at(bars, idx, min_tv_eok=500.0):
    """
    Kiwoom Monthly 20-MA Long-Consolidation Body Breakout formula:
      M20 = ma(C, 20)
      Cond_Under = Sum(C(1..12) < ma(C(1..12), 20), 12) >= 10
      Cond_Body  = (C > O) and ((C - O) >= (H - L) * 0.4)
      Cond_Cross = CrossUp(C, M20) or (C(1) >= ma(C(1), 20) and C(2) < ma(C(2), 20) and C > M20)
      + Monthly trading value >= min_tv_eok (stored from 500억+, UI defaults to 3,000억+)
    """
    if not bars or idx < 21 or idx >= len(bars):
        return False
    ym, o, h, l, c, vol, tv_eok = bars[idx]
    if c <= o or o <= 0 or tv_eok < min_tv_eok:
        return False
    rng = max(1, h - l)
    if (c - o) < rng * 0.4:
        return False

    closes = [b[4] for b in bars]
    m20_0 = _monthly_ma20_at(closes, idx)
    m20_1 = _monthly_ma20_at(closes, idx - 1)
    if m20_0 is None or m20_1 is None or c <= m20_0:
        return False

    c1 = closes[idx - 1]
    cross1 = c1 < m20_1 and c > m20_0
    cross2 = False
    if idx >= 21:
        m20_2 = _monthly_ma20_at(closes, idx - 2)
        if m20_2 is not None:
            cross2 = (closes[idx - 2] < m20_2) and (c1 >= m20_1) and (c > m20_0)
    if not (cross1 or cross2):
        return False

    under_cnt = 0
    for k in range(1, 13):
        t = idx - k
        mt = _monthly_ma20_at(closes, t)
        if mt is not None and closes[t] < mt:
            under_cnt += 1
    return under_cnt >= 10


def eval_monthly_60ma_base_at(bars, idx, min_mult=5.0, min_tv_eok=0.0):
    """
    Monthly Base Candle (월봉 기준봉):
      1. Bullish monthly candle (C > O) with monthly trading value >= min_tv_eok
      2. Monthly trading value >= min_mult x prior 12-month average trading value (default 9x in UI, stored from 5x+)
      3. CrossUp(C, MA60): prior month close <= prior MA60 and current month close > current MA60
    """
    if not bars or idx < 60 or idx >= len(bars):
        return False
    ym, o, h, l, c, vol, tv_eok = bars[idx]
    if c <= o or o <= 0 or tv_eok < min_tv_eok or tv_eok <= 0:
        return False
    prev12_tv = [b[6] for b in bars[idx - 12 : idx]]
    avg12_tv = sum(prev12_tv) / 12.0 if len(prev12_tv) == 12 else 0.0
    if avg12_tv <= 0 or (tv_eok / avg12_tv) < min_mult:
        return False
    closes = [b[4] for b in bars]
    ma60_0 = sum(closes[idx - 59 : idx + 1]) / 60.0
    ma60_1 = sum(closes[idx - 60 : idx]) / 60.0
    return closes[idx - 1] <= ma60_1 and c > ma60_0


_FUND_DISC_KW = (
    "단일판매", "공급계약", "자기주식소각", "주식소각", "자기주식취득", "무상증자",
    "영업(잠정)실적", "잠정실적", "매출액또는손익구조", "특허", "품목허가", "임상", "타법인주식", "수주"
)
_GOV_DISC_KW = ("최대주주 변경", "최대주주변경", "경영권", "공개매수", "합병", "분할")
_CAUTION_WARN_KW = ("투자위험종목 지정", "투자위험종목지정", "불성실공시", "관리종목", "감자결정", "상장적격성")
_CAUTION_DILUTE_KW = ("유상증자결정", "전환청구권행사", "전환청구권·신주인수권", "추가상장(국내CB", "추가상장(해외CB", "추가상장(BW", "신주인수권행사", "전환사채권발행결정")
_NOISE_DISC_KW = ("주주명부폐쇄", "정기주주총회", "임시주주총회결과", "기업설명회(IR)", "사외이사의선임", "감사보고서제출")
_FUND_NEWS_KW = (
    "수주", "공급계약", "자사주", "소각", "흑자전환", "사상 최대", "최대 실적", "영업익", "영업이익",
    "국책", "주관기관", "주관사 선정", "실증", "구축", "품목허가", "승인", "양산", "개발", "인수", "독점", "배당", "밸류업"
)
_SURGE_NEWS_KW = ("특징주", "상한가", "급등", "강세", "신고가", "돌파", "폭등", "매수세", "수혜")
_PENALTY_NEWS_KW = ("코스닥 거래상위", "코스피 거래상위", "[마감시황]", "[표]", "오늘의 증시", "장마감 후", "부고", "인사", "학술대회", "학술상", "[신간]")
_ORG_SUFFIX_RE = r"(?:법학회|학회|협회|기술협회|진흥협회|연구원|산업연구원|공사|공단|재단|연합회|조합|노동조합|노조|대학교|대학)"


def _clean_text(s):
    txt = html.unescape(str(s or ""))
    txt = re.sub(r"<[^>]+>", "", txt)
    txt = re.sub(r"\s+", " ", txt).strip()
    return txt


def _mentions_stock(text, stock_name):
    if not text or not stock_name:
        return False
    return bool(re.search(rf"{re.escape(stock_name)}(?!{_ORG_SUFFIX_RE})", text))


def _strip_corp_prefix(title, stock_name):
    t = _clean_text(title)
    for pat in (
        rf"^\(주\)\s*{re.escape(stock_name)}\s*",
        rf"^{re.escape(stock_name)}\s*\(주\)\s*",
        rf"^주식회사\s*{re.escape(stock_name)}\s*",
        rf"^{re.escape(stock_name)}\s*주식회사\s*",
        rf"^{re.escape(stock_name)}\s+",
    ):
        t = re.sub(pat, "", t)
    return t.strip() or _clean_text(title)


def _fetch_stock_catalyst_raw(code, min_target_ym):
    """Fetch official Naver stock disclosures + paginated stock news back to min_target_ym (up to 6 pages)."""
    disclosures = []
    try:
        dc = naver_get_json(f"/api/stock/{code}/disclosure?pageSize=50&page=1", retries=2)
        if isinstance(dc, list):
            for d in dc:
                dt_raw = str(d.get("datetime") or "").strip()
                if len(dt_raw) >= 10:
                    ymd = dt_raw[:10].replace("-", ".")
                    ym = int(dt_raw[:7].replace("-", "")) if dt_raw[:7].replace("-", "").isdigit() else 0
                    disclosures.append({
                        "ym": ym,
                        "date": ymd,
                        "title": _clean_text(d.get("title")),
                    })
    except Exception:
        pass

    news_items = []
    seen_ids = set()
    max_pages = 6
    for pg in range(1, max_pages + 1):
        try:
            nw = naver_get_json(f"/api/news/stock/{code}?pageSize=50&page={pg}", retries=2)
        except Exception:
            break
        if not isinstance(nw, list) or not nw:
            break
        page_yms = []
        for grp in nw:
            for it in (grp.get("items") or []):
                nid = str(it.get("id") or "")
                if nid in seen_ids:
                    continue
                seen_ids.add(nid)
                dt = str(it.get("datetime") or "").strip()
                if len(dt) < 8 or not dt[:8].isdigit():
                    continue
                ym = int(dt[:6])
                page_yms.append(ym)
                ymd = f"{dt[:4]}.{dt[4:6]}.{dt[6:8]}"
                title = _clean_text(it.get("titleFull") or it.get("title"))
                body = _clean_text(it.get("body"))
                press = _clean_text(it.get("officeName"))
                url = str(it.get("mobileNewsUrl") or "").strip()
                if not url and it.get("officeId") and it.get("articleId"):
                    url = f"https://n.news.naver.com/mnews/article/{it['officeId']}/{it['articleId']}"
                if title:
                    news_items.append({
                        "ym": ym,
                        "date": ymd,
                        "title": title,
                        "body": body,
                        "press": press,
                        "url": url,
                    })
        if not page_yms or min(page_yms) < min_target_ym:
            break
    return news_items, disclosures


def _build_ym_catalyst_summary(stock_name, sector_label, themes, bo_ym, news_items, disclosures, cur_ym):
    """Build structured official surge reason, disclosures, and 3-color signal for a base-candle month bo_ym."""
    # 1. Filter & rank news in bo_ym (fallback: allow adjacent next month if bo_ym was late month-end)
    ym_news = [n for n in news_items if n["ym"] == bo_ym]
    scored_news = []
    for n in ym_news:
        t = n["title"]
        b = n["body"]
        sc = 0
        name_in_title = _mentions_stock(t, stock_name)
        name_in_body = _mentions_stock(b, stock_name)
        if name_in_title:
            sc += 85
        elif name_in_body:
            sc += 25
        else:
            sc -= 25
        if "특징주" in t:
            sc += 65
        for kw in _SURGE_NEWS_KW:
            if kw in t:
                sc += 18
        for kw in _FUND_NEWS_KW:
            if kw in t:
                sc += 22
            elif name_in_title and kw in b:
                sc += 10
        for pkw in _PENALTY_NEWS_KW:
            if pkw in t and not name_in_title:
                sc -= 60
        scored_news.append((sc, n))

    scored_news.sort(key=lambda x: (x[0], x[1]["date"]), reverse=True)
    top_news = []
    seen_t_keys = set()
    for sc, n in scored_news:
        if sc < -5:
            continue
        t_key = re.sub(r"[^가-힣A-Za-z0-9]", "", n["title"])[:18]
        if t_key in seen_t_keys:
            continue
        seen_t_keys.add(t_key)
        clean_body = n["body"]
        if len(clean_body) > 125:
            clean_body = clean_body[:122].rstrip() + "..."
        has_mention = _mentions_stock(n["title"], stock_name) or _mentions_stock(n["body"], stock_name)
        top_news.append({
            "date": n["date"],
            "title": n["title"],
            "summary": clean_body if has_mention else "",
            "press": n["press"],
            "url": n["url"],
            "hasName": has_mention,
        })
        if len(top_news) >= 3:
            break

    # 2. Filter disclosures in bo_ym
    ym_discs_raw = [d for d in disclosures if d["ym"] == bo_ym]
    ym_discs = []
    seen_d = set()
    for d in ym_discs_raw:
        short_t = _strip_corp_prefix(d["title"], stock_name)
        if any(nk in short_t for nk in _NOISE_DISC_KW):
            continue
        if short_t in seen_d:
            continue
        seen_d.add(short_t)
        ym_discs.append({"date": d["date"], "title": short_t})

    # 3. Check recent follow-up (disclosures / news after bo_ym, or recent warnings in cur_ym)
    recent_cut_ym = (cur_ym - 1) if (cur_ym % 100 > 1) else (cur_ym - 89)
    recent_discs = []
    seen_rd = set()
    for d in disclosures:
        if d["ym"] < recent_cut_ym:
            continue
        short_t = _strip_corp_prefix(d["title"], stock_name)
        if any(nk in short_t for nk in _NOISE_DISC_KW):
            continue
        if short_t in seen_rd:
            continue
        seen_rd.add(short_t)
        recent_discs.append({"ym": d["ym"], "date": d["date"], "title": short_t})

    # Determine active caution / fundamental / theme 3-color signal
    caution_reasons = []
    check_pool = recent_discs if bo_ym >= recent_cut_ym else ([{"ym": bo_ym, **x} for x in ym_discs] + recent_discs)
    # Check active warnings (ignore if '해제' is newer than '지정')
    has_warn_release = any("해제" in d["title"] and ("투자경고" in d["title"] or "투자위험" in d["title"]) for d in recent_discs[:3])
    for d in recent_discs:
        dt = d["title"]
        if any(kw in dt for kw in _CAUTION_WARN_KW) and "예고" not in dt and not has_warn_release:
            caution_reasons.append("투자경고·시장경보")
            break
    for d in recent_discs:
        dt = d["title"]
        if any(kw in dt for kw in _CAUTION_DILUTE_KW):
            if "유상증자" in dt and "제3자배정" not in dt:
                caution_reasons.append("유상증자")
            else:
                caution_reasons.append("CB전환·물량주의")
            break

    fund_disc_hits = [d for d in ym_discs if any(kw in d["title"] for kw in _FUND_DISC_KW)]
    gov_disc_hits = [d for d in ym_discs if any(kw in d["title"] for kw in _GOV_DISC_KW)]
    fund_news_hit = any(
        n["hasName"] and any(kw in (n["title"] + " " + n["summary"]) for kw in _FUND_NEWS_KW)
        for n in top_news[:2]
    )

    if caution_reasons:
        signal = "CAUTION"
        signal_label = f"🔴 주의 ({caution_reasons[0]})"
    elif fund_disc_hits or fund_news_hit:
        signal = "FUNDAMENTAL"
        if any("소각" in d["title"] or "자기주식" in d["title"] for d in fund_disc_hits):
            signal_label = "🟢 공시·자사주환원"
        elif any("공급계약" in d["title"] or "단일판매" in d["title"] for d in fund_disc_hits):
            signal_label = "🟢 공시·수주계약"
        elif any("실적" in d["title"] or "손익구조" in d["title"] for d in fund_disc_hits):
            signal_label = "🟢 공시·실적호재"
        else:
            signal_label = "🟢 사업성과·수주"
    else:
        signal = "THEME"
        signal_label = "🟡 주도 테마·수급"

    # Build crisp 1~2 line core surge reason text
    reason_parts = []
    if fund_disc_hits:
        fd = fund_disc_hits[0]
        reason_parts.append(f"[공식공시] {fd['title']} ({fd['date']})")
    elif gov_disc_hits:
        gd = gov_disc_hits[0]
        reason_parts.append(f"[주요공시] {gd['title']} ({gd['date']})")
    if top_news:
        n0 = top_news[0]
        reason_parts.append(f"{n0['title']} ({n0['press']}, {n0['date']})")
        if len(top_news) >= 2 and len(" ".join(reason_parts)) < 95:
            reason_parts.append(f"{top_news[1]['title']} ({top_news[1]['press']})")
    if not reason_parts:
        th_txt = " · ".join(themes) if themes else (sector_label or "주도 섹터")
        if ym_discs:
            reason_parts.append(f"[{th_txt}] 수급 집중 및 월봉 60선 돌파 (당월 공시: {ym_discs[0]['title']})")
        else:
            reason_parts.append(f"[{th_txt}] 연관 섹터·테마 대량 수급 유입 (네이버증권 원문에서 당시 세부 뉴스·공시 확인)")

    # Build recent follow-up line
    followup_parts = []
    if recent_discs:
        for rd in recent_discs[:2]:
            if bo_ym == cur_ym and ((fund_disc_hits and rd["title"] == fund_disc_hits[0]["title"]) or (gov_disc_hits and rd["title"] == gov_disc_hits[0]["title"])):
                continue
            followup_parts.append(f"[공시 {rd['date'][5:]}] {rd['title']}")
    if bo_ym < cur_ym and news_items:
        latest_n = next((n for n in news_items if _mentions_stock(n["title"], stock_name) and n["ym"] > bo_ym), None)
        if latest_n:
            followup_parts.append(f"[최근뉴스 {latest_n['date'][5:]}] {latest_n['title']}")
    followup_text = " / ".join(followup_parts[:2]) if followup_parts else "기준봉 이후 특이 희석·경보 공시 없음 (추세·지지선 중심 대응)"

    return {
        "signal": signal,
        "signalLabel": signal_label,
        "reason": " / ".join(reason_parts),
        "followup": followup_text,
        "news": [{k: v for k, v in n.items() if k != "hasName"} for n in top_news[:2]],
        "disclosures": ym_discs[:3],
    }


def attach_monthly_base60_catalysts(monthly_archive, full_bars_map, cur_ym, force_rebuild=False):
    """
    Auto-collect and cache official Naver news & DART/KRX disclosures for Monthly Base Candle (BASE60) stocks
    within the recent 15 months (plus any historical 9x+ 300억+ base candle where disclosures exist).
    Historical base-candle months are cached permanently; only current-month / recent follow-ups refresh daily!
    """
    cat_cache = {}
    if not force_rebuild and os.path.exists(MONTHLY_CATALYST_CACHE_FILE):
        try:
            with open(MONTHLY_CATALYST_CACHE_FILE, "r", encoding="utf-8") as fp:
                raw = json.load(fp)
            if isinstance(raw, dict) and isinstance(raw.get("items"), dict):
                cat_cache = raw["items"]
        except Exception:
            cat_cache = {}

    cur_y, cur_m = divmod(cur_ym, 100)
    # 14 months back from cur_ym covers full RECENT12 across recent months
    back_total_m = (cur_y * 12 + (cur_m - 1)) - 13
    min_recent_ym = (back_total_m // 12) * 100 + (back_total_m % 12 + 1)
    today_str = datetime.now().strftime("%Y-%m-%d")

    targets = []
    for entry in monthly_archive:
        code = entry["code"]
        fbars = full_bars_map.get(code) or entry.get("bars") or []
        if len(fbars) < 61:
            continue
        qual_yms = []
        for idx in range(60, len(fbars)):
            ym = fbars[idx][0]
            if ym < 202501:
                continue
            if eval_monthly_60ma_base_at(fbars, idx, 5.0, 0.0):
                qual_yms.append(ym)
        if not qual_yms:
            continue
        recent_yms = [y for y in qual_yms if y >= min_recent_ym]
        # Focus network pagination on recent 1-year+ BASE60 stocks (fast & exact!)
        if not recent_yms and not any(eval_monthly_60ma_base_at(fbars, idx, 9.0, 300.0) for idx in range(60, len(fbars)) if fbars[idx][0] >= 202501):
            continue

        target_yms = sorted(set(recent_yms or qual_yms[-2:]))
        cached_rec = cat_cache.get(code)
        need_net = force_rebuild or not isinstance(cached_rec, dict)
        if not need_net:
            by_ym_cached = cached_rec.get("byYm") or {}
            if any(str(y) not in by_ym_cached for y in target_yms):
                need_net = True
            elif cur_ym in target_yms and cached_rec.get("updatedDate") != today_str:
                need_net = True
            elif any(y >= min_recent_ym for y in target_yms) and cached_rec.get("updatedDate") != today_str:
                # Refresh recent follow-up disclosures once per day for active recent-12m base60 stocks
                need_net = True
        targets.append((entry, target_yms, recent_yms, need_net))

    to_fetch = [(entry, target_yms, recent_yms) for (entry, target_yms, recent_yms, need_net) in targets if need_net]
    if to_fetch:
        def _worker(job):
            ent, t_yms, r_yms = job
            code = ent["code"]
            prev_by_ym = dict((cat_cache.get(code) or {}).get("byYm") or {})
            # Only paginate back to uncached months or cur_ym!
            uncached_yms = [y for y in t_yms if (y == cur_ym or str(y) not in prev_by_ym) and y >= min_recent_ym]
            min_fetch_ym = min(uncached_yms) if uncached_yms else cur_ym
            news_items, disclosures = _fetch_stock_catalyst_raw(code, min_fetch_ym)
            for y in t_yms:
                if str(y) in prev_by_ym and y != cur_ym:
                    # Update only followup & active caution signal from fresh page-1 disclosures/news!
                    refreshed = _build_ym_catalyst_summary(
                        ent["name"], ent.get("sector", ""), ent.get("themes", []),
                        y, news_items, disclosures, cur_ym
                    )
                    old_item = dict(prev_by_ym[str(y)])
                    old_item["followup"] = refreshed["followup"]
                    # If active recent caution popped up, reflect it; if old reason was good, keep old base-month news & reason!
                    if refreshed["signal"] == "CAUTION":
                        old_item["signal"] = "CAUTION"
                        old_item["signalLabel"] = refreshed["signalLabel"]
                    prev_by_ym[str(y)] = old_item
                else:
                    prev_by_ym[str(y)] = _build_ym_catalyst_summary(
                        ent["name"], ent.get("sector", ""), ent.get("themes", []),
                        y, news_items, disclosures, cur_ym
                    )
            return code, {"updatedDate": today_str, "updatedYm": cur_ym, "byYm": prev_by_ym}

        with ThreadPoolExecutor(max_workers=16) as ex:
            futs = [ex.submit(_worker, jb) for jb in to_fetch]
            for f in as_completed(futs):
                try:
                    c_code, rec = f.result()
                    cat_cache[c_code] = rec
                except Exception:
                    continue

        try:
            _atomic_write_json(
                MONTHLY_CATALYST_CACHE_FILE,
                {"updatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "items": cat_cache},
            )
        except Exception:
            pass

    for entry, target_yms, _, _ in targets:
        rec = cat_cache.get(entry["code"])
        if isinstance(rec, dict) and rec.get("byYm"):
            entry["base60Catalysts"] = rec["byYm"]


def collect_monthly_20ma_stocks(all_common, sector_catalog, latest_date="", force_rebuild=False, status_cb=None):
    """
    Scan 100% of domestic common stocks (2,570+) for Monthly 20-MA Long-Consolidation Breakout & Subsequent Pullbacks.
    Stores all stocks that triggered a >=500억 breakout in any month from 2025-01 ~ current month
    so the UI can filter >=3,000억 (default), >=2,000억, >=1,000억, >=500억, switch months, and inspect pullbacks!
    """
    cur_ym = int(latest_date[:4] + latest_date[5:7]) if latest_date and len(latest_date) >= 7 else int(datetime.now().strftime("%Y%m"))
    min_archive_ym = 202501
    cache_items = {}
    need_full = force_rebuild

    if not force_rebuild and os.path.exists(MONTHLY_CACHE_FILE):
        try:
            with open(MONTHLY_CACHE_FILE, "r", encoding="utf-8") as fp:
                raw_cache = json.load(fp)
            if isinstance(raw_cache, dict) and isinstance(raw_cache.get("items"), dict):
                cache_items = raw_cache["items"]
            age_hours = (time.time() - os.path.getmtime(MONTHLY_CACHE_FILE)) / 3600.0
            ts_str = raw_cache.get("updatedAt")
            if isinstance(ts_str, str) and len(ts_str) >= 19:
                try:
                    dt_cached = datetime.strptime(ts_str[:19], "%Y-%m-%d %H:%M:%S")
                    age_hours = max(0.0, (datetime.now() - dt_cached).total_seconds() / 3600.0)
                except Exception:
                    pass
            if age_hours >= 168 or len(cache_items) < int(len(all_common) * 0.90):
                need_full = True
        except Exception:
            need_full = True
    else:
        need_full = True

    def _needs_monthly_refresh(cand, bars):
        if not bars or len(bars) < 22:
            return not bars  # fetch if missing; skip newly listed (<22m) once cached unless month rolled over
        last = bars[-1]
        if last[0] != cur_ym:
            return True
        tc = cand.get("todayClose") or last[4]
        if tc <= 0:
            return False
        # 1. Refresh if any recent month (>=2025-01) already qualified so current price/pullback stays live!
        for idx in range(max(21, len(bars) - 24), len(bars)):
            if bars[idx][0] >= min_archive_ym and (
                eval_monthly_20ma_breakout_at(bars, idx, 500.0)
                or eval_monthly_60ma_base_at(bars, idx, 5.0, 0.0)
            ):
                return True
        # 2. Refresh if close is near/above 20-month MA or crossing 60-month MA!
        closes = [b[4] for b in bars[:-1]] + [tc]
        if len(closes) >= 61:
            m60_cur = sum(closes[-60:]) / 60.0
            m60_prev = sum(closes[-61:-1]) / 60.0
            if closes[-2] <= m60_prev and tc >= m60_cur * 0.90:
                return True
        m20_cur = _monthly_ma20_at(closes, len(closes) - 1)
        if m20_cur and tc >= m20_cur * 0.88:
            under_cnt = 0
            for k in range(1, 13):
                t = len(closes) - 1 - k
                mt = _monthly_ma20_at(closes, t)
                if mt is not None and closes[t] < mt:
                    under_cnt += 1
            if under_cnt >= 9:
                return True
        return False

    to_fetch = []
    if force_rebuild:
        to_fetch = list(all_common)
    else:
        for cand in all_common:
            bars = cache_items.get(cand["code"])
            if need_full and not bars:
                to_fetch.append(cand)
            elif _needs_monthly_refresh(cand, bars):
                to_fetch.append(cand)

    total_f = len(to_fetch)
    if total_f > 0:
        done_f = 0
        failed_cands = []
        with ThreadPoolExecutor(max_workers=24) as ex:
            fut_map = {ex.submit(fetch_monthly_candles, c["code"], 2): c for c in to_fetch}
            for f in as_completed(fut_map):
                done_f += 1
                if status_cb and (done_f % 80 == 0 or done_f == total_f):
                    status_cb(done_f, total_f)
                cand = fut_map[f]
                try:
                    bars = f.result()
                    if bars:
                        cache_items[cand["code"]] = bars
                    else:
                        failed_cands.append(cand)
                except Exception:
                    failed_cands.append(cand)

        if failed_cands:
            time.sleep(0.4)
            with ThreadPoolExecutor(max_workers=8) as ex:
                fut_map2 = {ex.submit(fetch_monthly_candles, c["code"], 3): c for c in failed_cands}
                for f in as_completed(fut_map2):
                    cand = fut_map2[f]
                    try:
                        bars = f.result()
                        if bars:
                            cache_items[cand["code"]] = bars
                    except Exception:
                        continue

        try:
            with open(MONTHLY_CACHE_FILE, "w", encoding="utf-8") as fp:
                json.dump(
                    {"updatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "items": cache_items},
                    fp,
                    ensure_ascii=False,
                )
        except Exception:
            pass

    monthly_archive = []
    available_yms = set()
    for cand in all_common:
        code = cand["code"]
        bars = cache_items.get(code)
        if not bars or len(bars) < 22:
            continue
        qualified = False
        for b in bars:
            if b[0] >= min_archive_ym:
                available_yms.add(b[0])
        for idx in range(21, len(bars)):
            ym = bars[idx][0]
            if ym < 202407:
                continue
            if eval_monthly_20ma_breakout_at(bars, idx, 500.0) or eval_monthly_60ma_base_at(bars, idx, 5.0, 0.0):
                qualified = True
                break
        if not qualified:
            continue

        cat_info = sector_catalog.get(code, {})
        s_major, s_sub, s_label = classify_2tier_sector(
            code, cand["name"], cat_info.get("industry", ""), cat_info.get("themes", [])
        )
        themes = (cat_info.get("themes") or [])[:3]
        all_closes = [b[4] for b in bars]
        monthly_archive.append({
            "code": code,
            "name": cand["name"],
            "market": cand["market"],
            "type": cand["type"],
            "sector": s_label,
            "sectorMajor": s_major,
            "themes": themes,
            "listedMonths": len(bars),
            "bars": bars[-60:],              # 5 years (60 monthly candles) for crisp Kiwoom chart
            "allClosesForMa": all_closes[-120:],  # 10 years of closes so MA10/MA20/MA60 & Cond_Under work from bar 0!
        })

    attach_monthly_base60_catalysts(monthly_archive, cache_items, cur_ym, force_rebuild=force_rebuild)

    available_yms.add(cur_ym)
    ym_list = sorted(y for y in available_yms if min_archive_ym <= y <= cur_ym)
    return monthly_archive, ym_list, cur_ym


MIN_UNIVERSE_OK = 2000   # 보통주 전종목 수가 이보다 적으면 목록 수집이 부분 실패한 것으로 간주
MIN_CANDIDATES_OK = 30   # 후보 종목이 이보다 적으면 수집 이상으로 간주


def _validate_dataset(ds):
    """새 데이터셋이 비정상(부분 수집 실패·과거 날짜 역행)이면 예외를 던져 기존 정상 파일을 보존한다."""
    problems = []
    dates = ds.get("dates") or []
    if len(dates) < 200:
        problems.append(f"거래일 수 부족({len(dates)}일)")
    if len(ds.get("kospi") or []) != len(dates) or len(ds.get("samsung") or []) != len(dates):
        problems.append("지수/삼성전자 길이 불일치")
    if ds.get("kospiOhlc") is not None and len(ds.get("kospiOhlc") or []) != len(dates):
        problems.append("코스피 OHLC 길이 불일치")
    if int(ds.get("scannedTotal") or 0) < MIN_UNIVERSE_OK:
        problems.append(f"전종목 수 이상({ds.get('scannedTotal')}개)")
    if len(ds.get("stocks") or []) < MIN_CANDIDATES_OK:
        problems.append(f"후보 종목 수 이상({len(ds.get('stocks') or [])}개)")
    if not ds.get("yearlyArchive"):
        problems.append("연봉 아카이브 비어 있음")
    if not ds.get("monthlyArchive"):
        problems.append("월봉 아카이브 비어 있음")
    try:
        if os.path.exists(CACHE_FILE):
            with open(CACHE_FILE, "r", encoding="utf-8") as fp:
                prev_dates = (json.load(fp).get("dates") or [])
            if prev_dates and dates and dates[-1] < prev_dates[-1]:
                problems.append(f"최신일 역행({dates[-1]} < 기존 {prev_dates[-1]})")
    except Exception:
        pass
    if problems:
        raise RuntimeError("데이터 검증 실패 - 기존 파일 보존: " + ", ".join(problems))


def _atomic_write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fp:
        json.dump(obj, fp, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


def collect_live_dataset():
    """Full-market KOSPI + KOSDAQ 4-month (80+ trading days, incl. today) scan."""
    global _fetch_status
    with _fetch_lock:
        t0 = time.time()
        _fetch_status = {"running": True, "progress": 2, "message": "코스피 지수 및 전 종목 목록 수집 중...", "lastError": None}
        try:
            dates, kospi, kospi_ohlc = fetch_index_history("KOSPI", pages=4, page_size=60)
            if not dates:
                raise RuntimeError("코스피 지수 데이터를 불러오지 못했습니다.")

            all_common, all_etfs, mkt_counts = fetch_all_market_common_stocks(include_etfs=True)
            sector_catalog = build_or_load_sector_theme_catalog(force_rebuild=False)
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
                # 일시적 네트워크/레이트리밋 실패로 후보가 조용히 누락되지 않도록 최대 3회 재시도
                rows = None
                for attempt in range(3):
                    try:
                        rows = fetch_stock_pages(
                            cand["code"],
                            page_list=[1, 2],
                            page_size=45,
                            latest_exact_tv_eok=cand["todayTvEok"] if cand["todayTvEok"] > 0 else None,
                        )
                    except Exception:
                        rows = None
                    if rows:
                        break
                    time.sleep(0.4 * (attempt + 1))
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
                # (실패해도 후보를 버리지 않도록 재시도 후 4개월치 데이터로라도 유지)
                extra = {}
                for attempt in range(3):
                    try:
                        extra = fetch_stock_pages(cand["code"], page_list=[2, 3, 4], page_size=60)
                    except Exception:
                        extra = {}
                    if extra:
                        break
                    time.sleep(0.4 * (attempt + 1))
                try:
                    fin = fetch_annual_revenue_info(cand["code"]) or {}
                except Exception:
                    fin = {}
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
                        cat_info = sector_catalog.get(cand["code"], {})
                        s_major, s_sub, s_label = classify_2tier_sector(
                            cand["code"],
                            cand["name"],
                            cat_info.get("industry", ""),
                            cat_info.get("themes", []),
                        )
                        stocks.append({
                            "code": cand["code"],
                            "name": cand["name"],
                            "market": cand["market"],
                            "type": cand["type"],
                            "sector": s_label,
                            "sectorMajor": s_major,
                            "sectorSub": s_sub,
                            "themes": (cat_info.get("themes") or [])[:5],
                            "group": s_major,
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

            # Pass 3: Collect Separate Yearly Breakout & 10-MA Turnaround List across 100% of common stocks + ETFs
            _fetch_status.update({
                "progress": 96,
                "message": f"전 종목({total_universe:,}개) + ETF({len(all_etfs):,}개) 연봉 전고점·10이평선 돌파 스캔 중...",
            })
            yearly_archive, y_min_yr, y_max_yr = collect_yearly_breakout_stocks(
                all_common,
                sector_catalog,
                latest_date=dates[-1] if dates else "",
                force_rebuild=False,
                status_cb=lambda d, tot: _fetch_status.update({
                    "progress": 96 + int((d / max(1, tot)) * 3),
                    "message": f"연봉 시세 갱신 중... ({d:,} / {tot:,})",
                }),
                all_etfs=all_etfs,
            )

            # Pass 4: Collect Monthly 20-MA Long-Consolidation (10/12m) Body Breakout & Pullback Archive across 100% of common stocks
            _fetch_status.update({
                "progress": 98,
                "message": f"전 종목({total_universe:,}개) 월봉 20이평 장기침체 돌파·눌림 스캔 중...",
            })
            monthly_archive, m_ym_list, m_cur_ym = collect_monthly_20ma_stocks(
                all_common,
                sector_catalog,
                latest_date=dates[-1] if dates else "",
                force_rebuild=False,
            )

            elapsed = round(time.time() - t0, 1)

            dataset = {
                "dates": dates,
                "kospi": kospi,
                "kospiOhlc": kospi_ohlc,
                "samsung": samsung_aligned,
                "hasSamsung": len(samsung_aligned) == len(dates) and last_sam > 0,
                "hasKospi": True,
                "isSnapshot": False,
                "isDemo": False,
                "isLive": True,
                "scannedTotal": total_universe,
                "scannedKospi": mkt_counts["KOSPI"],
                "scannedKosdaq": mkt_counts["KOSDAQ"],
                "scannedEtf": len(all_etfs),
                "scanWindowDays": 80,
                "scanElapsedSec": elapsed,
                "sourceName": f"코스피·코스닥 전종목({total_universe:,}개) 4개월 전수",
                "fetchedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "stocks": stocks,
                "yearlyArchive": yearly_archive,
                "yearlyMinYear": y_min_yr,
                "yearlyMaxYear": y_max_yr,
                "yearlyScannedTotal": total_universe + len(all_etfs),
                "yearlyCommonTotal": total_universe,
                "yearlyEtfTotal": len(all_etfs),
                "monthlyArchive": monthly_archive,
                "monthlyYmList": m_ym_list,
                "monthlyMaxYm": m_cur_ym,
                "monthlyScannedTotal": total_universe,
            }
            try:
                enrich_tracka_daily_stocks(dataset, sector_catalog)
            except Exception:
                pass
            try:
                dataset["qualityMap"] = build_quality_map_for_dataset(dataset, force_rebuild=False)
            except Exception:
                dataset["qualityMap"] = {}
            try:
                dataset["tradePlanIntel"] = build_tradeplan_intel_for_dataset(dataset)
            except Exception:
                dataset["tradePlanIntel"] = {}

            _validate_dataset(dataset)          # 비정상 데이터면 여기서 예외 -> 기존 정상 파일 유지
            _atomic_write_json(CACHE_FILE, dataset)  # 쓰기 도중 중단돼도 파일이 깨지지 않도록 원자적 교체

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
    sector_catalog = build_or_load_sector_theme_catalog(force_rebuild=False)
    cat_info = sector_catalog.get(code, {})
    s_major, s_sub, s_label = classify_2tier_sector(
        code, name, cat_info.get("industry", ""), cat_info.get("themes", [])
    )
    stock_obj = {
        "code": code,
        "name": name,
        "market": market,
        "type": sec_type,
        "sector": s_label,
        "sectorMajor": s_major,
        "sectorSub": s_sub,
        "themes": (cat_info.get("themes") or [])[:5],
        "group": s_major,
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
        _atomic_write_json(CACHE_FILE, ds)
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

        if path == "/api/yearly-stock":
            code = re.sub(r"[^0-9A-Za-z]", "", qs.get("code", [""])[0]).upper().zfill(6)
            try:
                try:
                    info = naver_get_json(f"/api/stock/{code}/basic")
                except Exception:
                    info = naver_get_json(f"/api/etf/{code}/basic")
                name = info.get("stockName") or code
                end_type = str(info.get("stockEndType") or "").lower()
                sec_type = "ETF" if end_type == "etf" else infer_security_type(code, name, end_type)
                exch = (info.get("stockExchangeName") or "").upper()
                market = "ETF" if sec_type == "ETF" else ("KOSDAQ" if "KOSDAQ" in exch or "코스닥" in exch else "KOSPI")
                bars = fetch_yearly_candles(code)
                if len(bars) < 2:
                    raise ValueError(f"{name}({code}) 연봉 데이터가 부족합니다.")
                if sec_type == "ETF":
                    s_major, s_sub, s_label, is_parking = classify_etf_2tier(name)
                    themes = [s_sub]
                else:
                    catalog = build_or_load_sector_theme_catalog(force_rebuild=False)
                    cat_info = catalog.get(code, {})
                    s_major, s_sub, s_label = classify_2tier_sector(
                        code, name, cat_info.get("industry", ""), cat_info.get("themes", [])
                    )
                    themes = (cat_info.get("themes") or [])[:5]
                    is_parking = False
                # Build custom view object even if not matched!
                cur = bars[-1]
                yr, o, h, l, c, v = cur
                rng = max(1, h - l)
                prev5 = bars[-6:-1]
                prev5_high = max(b[2] for b in prev5) if prev5 else 0
                prev5_body_high = max(max(b[1], b[4]) for b in prev5) if prev5 else 0
                closes = [b[4] for b in bars]
                n = len(closes)
                ma5 = round(sum(closes[-5:]) / 5.0) if n >= 5 else None
                ma10 = round(sum(closes[-10:]) / 10.0) if n >= 10 else None
                below_ma10_years = 0
                if n >= 13:
                    for idx in range(n - 2, 8, -1):
                        if closes[idx] <= sum(closes[idx - 9 : idx + 1]) / 10.0:
                            below_ma10_years += 1
                        else:
                            break
                prev_vols = [b[5] for b in prev5 if b[5] > 0]
                avg_vol_5y = (sum(prev_vols) / len(prev_vols)) if prev_vols else v
                item = {
                    "code": code,
                    "name": name,
                    "market": market,
                    "type": sec_type,
                    "isParkingEtf": is_parking,
                    "sector": s_label,
                    "sectorMajor": s_major,
                    "sectorSub": s_sub,
                    "themes": themes,
                    "year": yr, "open": o, "high": h, "low": l, "close": c, "volume": v,
                    "bodyGainPct": round(((c - o) / max(1, o)) * 100.0, 1),
                    "yoyGainPct": round(((c - bars[-2][4]) / max(1, bars[-2][4])) * 100.0, 1),
                    "upperWickPct": round(((h - c) / rng) * 100.0, 1),
                    "dropFromHighPct": round(((h - c) / max(1, h)) * 100.0, 1),
                    "prev5High": prev5_high,
                    "prev5BodyHigh": prev5_body_high,
                    "prev5Count": len(prev5),
                    "breakoutPct": round(((c - prev5_high) / max(1, prev5_high)) * 100.0, 1) if prev5_high > 0 else 0.0,
                    "ma5": ma5, "ma10": ma10,
                    "aboveMa10Pct": round(((c - ma10) / ma10) * 100.0, 1) if ma10 else None,
                    "belowMa10Years": below_ma10_years,
                    "volRatioPct": round((v / max(1, avg_vol_5y)) * 100.0, 1),
                    "condABase": bool(c > o and prev5 and c > prev5_high),
                    "condB": bool(c > o and ma10 is not None and below_ma10_years >= 3 and c > ma10),
                    "listedYears": n,
                    "bars": [b for b in bars if b[0] >= 2005],
                    "allClosesForMa": closes[-25:],
                    "isCustomLookup": True,
                }
                return self._send_json({"ok": True, "yearlyStock": item})
            except Exception as e:
                return self._send_json({"ok": False, "error": str(e)}, status=400)

        if path == "/api/monthly-stock":
            code = re.sub(r"[^0-9A-Za-z]", "", qs.get("code", [""])[0]).upper().zfill(6)
            try:
                info = naver_get_json(f"/api/stock/{code}/basic")
                name = info.get("stockName") or code
                end_type = str(info.get("stockEndType") or "").lower()
                sec_type = infer_security_type(code, name, end_type)
                exch = (info.get("stockExchangeName") or "").upper()
                market = "KOSDAQ" if "KOSDAQ" in exch or "코스닥" in exch else "KOSPI"
                bars = fetch_monthly_candles(code)
                if len(bars) < 6:
                    raise ValueError(f"{name}({code}) 월봉 데이터가 부족합니다.")
                catalog = build_or_load_sector_theme_catalog(force_rebuild=False)
                cat_info = catalog.get(code, {})
                s_major, s_sub, s_label = classify_2tier_sector(
                    code, name, cat_info.get("industry", ""), cat_info.get("themes", [])
                )
                themes = (cat_info.get("themes") or [])[:3]
                all_closes = [b[4] for b in bars]
                item = {
                    "code": code,
                    "name": name,
                    "market": market,
                    "type": sec_type,
                    "sector": s_label,
                    "sectorMajor": s_major,
                    "themes": themes,
                    "listedMonths": len(bars),
                    "bars": bars[-60:],
                    "allClosesForMa": all_closes[-120:],
                    "isCustomLookup": True,
                }
                if len(bars) >= 61:
                    cur_ym_now = bars[-1][0]
                    qual_yms = [bars[idx][0] for idx in range(60, len(bars)) if bars[idx][0] >= 202501 and eval_monthly_60ma_base_at(bars, idx, 5.0, 0.0)]
                    if qual_yms:
                        nw_items, dc_items = _fetch_stock_catalyst_raw(code, min(qual_yms[-2:]))
                        item["base60Catalysts"] = {
                            str(y): _build_ym_catalyst_summary(name, s_label, themes, y, nw_items, dc_items, cur_ym_now)
                            for y in qual_yms[-3:]
                        }
                return self._send_json({"ok": True, "monthlyStock": item})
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
    _atomic_write_json(CACHE_FILE, ds)
    return ds


def enrich_cached_sectors():
    """Fast-enrich existing live_market_data.json with 2-tier [sectorMajor · sectorSub] labels across stocks, monthlyArchive & yearlyArchive."""
    if not os.path.exists(CACHE_FILE):
        return collect_live_dataset()
    catalog = build_or_load_sector_theme_catalog(force_rebuild=False)
    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
        ds = json.load(fp)
    for st in ds.get("stocks", []):
        cat_info = catalog.get(st["code"], {})
        s_major, s_sub, s_label = classify_2tier_sector(
            st["code"], st["name"], cat_info.get("industry", ""), cat_info.get("themes", [])
        )
        st["sector"] = s_label
        st["sectorMajor"] = s_major
        st["sectorSub"] = s_sub
        st["themes"] = (cat_info.get("themes") or [])[:5]
        st["group"] = s_major
    for key in ("monthlyArchive", "yearlyArchive"):
        for item in ds.get(key, []):
            if item.get("type") == "ETF":
                continue
            cat_info = catalog.get(item["code"], {})
            s_major, s_sub, s_label = classify_2tier_sector(
                item["code"], item["name"], cat_info.get("industry", ""), cat_info.get("themes", [])
            )
            item["sector"] = s_label
            item["sectorMajor"] = s_major
            item["sectorSub"] = s_sub
            item["themes"] = (cat_info.get("themes") or [])[:5]
    _atomic_write_json(CACHE_FILE, ds)
    return ds


def enrich_cached_yearly(force_rebuild=False):
    """Build/update multi-year (2021~current) yearlyArchive (Common + ETFs) inside existing live_market_data.json."""
    if not os.path.exists(CACHE_FILE):
        return collect_live_dataset()
    all_common, all_etfs, mkt_counts = fetch_all_market_common_stocks(include_etfs=True)
    catalog = build_or_load_sector_theme_catalog(force_rebuild=False)
    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
        ds = json.load(fp)
    latest_date = (ds.get("dates") or [""])[-1]
    yearly_archive, y_min_yr, y_max_yr = collect_yearly_breakout_stocks(
        all_common, catalog, latest_date=latest_date, force_rebuild=force_rebuild, all_etfs=all_etfs
    )
    ds.pop("yearlyStocks", None)
    ds.pop("yearlyPullbackStocks", None)
    ds["yearlyArchive"] = yearly_archive
    ds["yearlyMinYear"] = y_min_yr
    ds["yearlyMaxYear"] = y_max_yr
    ds["yearlyScannedTotal"] = len(all_common) + len(all_etfs)
    ds["yearlyCommonTotal"] = len(all_common)
    ds["yearlyEtfTotal"] = len(all_etfs)
    ds["scannedEtf"] = len(all_etfs)
    _atomic_write_json(CACHE_FILE, ds)
    return ds


def enrich_cached_kospi_ohlc():
    """Fast-enrich live_market_data.json with exact daily KOSPI OHLC candles."""
    if not os.path.exists(CACHE_FILE):
        return collect_live_dataset()
    dates, kospi, kospi_ohlc = fetch_index_history("KOSPI", pages=4, page_size=60)
    ohlc_map = {d: ohlc for d, ohlc in zip(dates, kospi_ohlc)}
    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
        ds = json.load(fp)
    ds_dates = ds.get("dates") or []
    ds_kospi = ds.get("kospi") or []
    aligned_ohlc = []
    for i, d in enumerate(ds_dates):
        if d in ohlc_map:
            aligned_ohlc.append(ohlc_map[d])
        else:
            c = ds_kospi[i] if i < len(ds_kospi) else 0
            p = ds_kospi[i - 1] if i > 0 and i - 1 < len(ds_kospi) else c
            aligned_ohlc.append([p, max(p, c), min(p, c), c])
    ds["kospiOhlc"] = aligned_ohlc
    _atomic_write_json(CACHE_FILE, ds)
    return ds


def enrich_cached_monthly(force_rebuild=False):
    """Build/update monthlyArchive (Monthly 20-MA Breakout & Pullback) inside existing live_market_data.json."""
    if not os.path.exists(CACHE_FILE):
        return collect_live_dataset()
    all_common, mkt_counts = fetch_all_market_common_stocks(include_etfs=False)
    catalog = build_or_load_sector_theme_catalog(force_rebuild=False)
    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
        ds = json.load(fp)
    latest_date = (ds.get("dates") or [""])[-1]
    monthly_archive, m_ym_list, m_cur_ym = collect_monthly_20ma_stocks(
        all_common, catalog, latest_date=latest_date, force_rebuild=force_rebuild
    )
    ds["monthlyArchive"] = monthly_archive
    ds["monthlyYmList"] = m_ym_list
    ds["monthlyMaxYm"] = m_cur_ym
    ds["monthlyScannedTotal"] = len(all_common)
    _atomic_write_json(CACHE_FILE, ds)
    return ds


# =============================================================================
# 3-TIER BLUE-CHIP + DISCLOSURE SAFETY + YEARLY PULLBACK MANUAL ENGINE
# (키움종합차트 14_kk charty와 100% 동일한 우량주 3단계·안전장치·연봉눌림 타점 기준)
# =============================================================================
DILUTION_PATTERNS = [
    (re.compile(r"유상증자결정|주주배정후실권주|제3자배정유상증자"), "유상증자"),
    (re.compile(r"전환사채권발행결정|신주인수권부사채권발행결정|교환사채권발행결정"), "CB/BW발행"),
    (re.compile(r"전환청구권행사|추가상장\(국내CB|추가상장\(국내BW"), "CB/BW물량출회"),
    (re.compile(r"감자결정|자본감소"), "감자"),
    (re.compile(r"관리종목|상장폐지|거래정지|불성실공시법인"), "관리·거래유의"),
]

FINANCE_SECTOR_RE = re.compile(r"금융|은행|증권|보험|캐피탈|저축")


def _extract_finance_series(fi, row_titles):
    if not isinstance(fi, dict):
        return []
    tr_list = fi.get("trTitleList") or []
    row_list = fi.get("rowList") or []
    target = None
    for row in row_list:
        t = str(row.get("title") or "").replace(" ", "")
        if any(t == k or k in t for k in row_titles):
            target = row
            break
    if not target:
        return []
    cols = target.get("columns") or {}
    out = []
    for c in tr_list:
        k = c.get("key")
        raw = (cols.get(k) or {}).get("value")
        if raw is None or str(raw).strip() in ("", "-", "N/A"):
            continue
        val = parse_num(raw)
        is_est = str(c.get("isConsensus", "N")).upper() == "Y"
        out.append({"key": str(k or ""), "title": str(c.get("title") or k).rstrip("."), "isEst": is_est, "val": val})
    out.sort(key=lambda x: x["key"])
    return out


def fetch_quality_finance_and_disclosure(code):
    """Fetch annual/quarter financials + recent 6-month dilution/risk disclosure from Naver mobile API."""
    ann_fi = None
    qtr_fi = None
    dilution = None
    try:
        d_ann = naver_get_json(f"/api/stock/{code}/finance/annual", retries=1)
        ann_fi = d_ann.get("financeInfo") if isinstance(d_ann, dict) else None
    except Exception:
        pass
    try:
        d_qtr = naver_get_json(f"/api/stock/{code}/finance/quarter", retries=1)
        qtr_fi = d_qtr.get("financeInfo") if isinstance(d_qtr, dict) else None
    except Exception:
        pass
    try:
        disc_list = naver_get_json(f"/api/stock/{code}/disclosure?pageSize=12&page=1", retries=1)
        if isinstance(disc_list, list):
            cutoff_ts = time.time() - 180 * 86400
            for it in disc_list:
                title = str(it.get("title") or "")
                if not title or "철회" in title:
                    continue
                dt_str = str(it.get("datetime") or "")
                if len(dt_str) >= 10:
                    try:
                        dt_ts = datetime.strptime(dt_str[:10], "%Y-%m-%d").timestamp()
                        if dt_ts < cutoff_ts:
                            continue
                    except Exception:
                        pass
                for pat, label in DILUTION_PATTERNS:
                    if pat.search(title):
                        d_short = dt_str[:10] if len(dt_str) >= 10 else ""
                        dilution = f"{label}({d_short})" if d_short else label
                        break
                if dilution:
                    break
    except Exception:
        pass

    ann_opm = _extract_finance_series(ann_fi, ["영업이익률"])
    ann_debt = _extract_finance_series(ann_fi, ["부채비율"])
    qtr_debt = _extract_finance_series(qtr_fi, ["부채비율"])
    ann_rev = _extract_finance_series(ann_fi, ["매출액", "영업수익", "이자수익"])
    ann_op = _extract_finance_series(ann_fi, ["영업이익"])
    qtr_op = _extract_finance_series(qtr_fi, ["영업이익"])

    return {
        "annOpm": ann_opm,
        "annDebt": ann_debt,
        "qtrDebt": qtr_debt,
        "annRev": ann_rev,
        "annOp": ann_op,
        "qtrOp": qtr_op,
        "dilution": dilution,
        "fetchedAt": int(time.time()),
    }


def _calc_growth(prev_v, cur_v):
    if prev_v is None or cur_v is None or prev_v <= 0:
        return None
    return round(((cur_v - prev_v) / prev_v) * 100.0, 1)


def build_quality_map_for_dataset(ds, force_rebuild=False):
    """Build qualityMap (3-tier blue-chip + disclosure/liquidity safety + yearly pullback manual) for live_market_data.json."""
    y_max = int(ds.get("yearlyMaxYear") or datetime.now().year)
    candidates = {}

    # 1) 연봉 돌파 + 연봉 눌림 (최신 연도 활성 보통주)
    for item in ds.get("yearlyArchive") or []:
        if item.get("type") != "COMMON":
            continue
        bars = item.get("bars") or []
        if len(bars) < 2 or bars[-1][0] != y_max:
            continue
        ev_bo = evaluate_yearly_bars(bars)
        ev_pb = evaluate_yearly_pullback_bars(bars)
        if ev_bo is None and ev_pb is None:
            continue
        candidates[item["code"]] = {
            "code": item["code"],
            "name": item.get("name") or item["code"],
            "sector": item.get("sector") or "",
            "sectorMajor": item.get("sectorMajor") or "",
            "isYearlyPb": ev_pb is not None,
            "yearlyOpen": bars[-1][1],
            "yearlyClose": bars[-1][4],
            "yearlyDropPct": round(((bars[-1][4] - bars[-1][1]) / bars[-1][1]) * 100.0, 1) if bars[-1][1] > 0 else 0.0,
        }

    # 2) 월봉 포착 / 검색타점 보통주 추가
    for item in ds.get("monthlyArchive") or []:
        if item.get("type") != "COMMON":
            continue
        c = item["code"]
        if c not in candidates:
            candidates[c] = {
                "code": c,
                "name": item.get("name") or c,
                "sector": item.get("sector") or "",
                "sectorMajor": item.get("sectorMajor") or "",
                "isYearlyPb": False,
            }
    for item in ds.get("stocks") or []:
        if item.get("type") and item.get("type") != "COMMON":
            continue
        c = item["code"]
        if c not in candidates:
            candidates[c] = {
                "code": c,
                "name": item.get("name") or c,
                "sector": item.get("sector") or "",
                "sectorMajor": item.get("sectorMajor") or "",
                "isYearlyPb": False,
            }

    # 월봉 캐시 로드 (거래대금 유동성 및 당해 첫 월봉 양봉 타점 산출용)
    monthly_by_code = {}
    if os.path.exists(MONTHLY_CACHE_FILE):
        try:
            with open(MONTHLY_CACHE_FILE, "r", encoding="utf-8") as fp:
                mc = json.load(fp)
            if isinstance(mc, dict) and isinstance(mc.get("items"), dict):
                monthly_by_code = mc["items"]
        except Exception:
            pass
    for item in ds.get("monthlyArchive") or []:
        if item.get("bars"):
            monthly_by_code[item["code"]] = item["bars"]

    # 일봉 평균 거래대금 맵 (ds["stocks"] 기준)
    daily_tv_by_code = {}
    for s in ds.get("stocks") or []:
        ser = [b for b in (s.get("series") or []) if not b.get("synthetic")]
        if ser:
            rec20 = ser[-20:]
            avg_tv = sum(float(b.get("tradingValue") or 0) for b in rec20) / len(rec20)
            daily_tv_by_code[s["code"]] = round(avg_tv, 1)

    # 24시간 재무·공시 캐시 로드
    fin_cache = {}
    if not force_rebuild and os.path.exists(QUALITY_CACHE_FILE):
        try:
            with open(QUALITY_CACHE_FILE, "r", encoding="utf-8") as fp:
                raw_c = json.load(fp)
            if isinstance(raw_c, dict) and isinstance(raw_c.get("items"), dict):
                fin_cache = raw_c["items"]
        except Exception:
            pass

    now_ts = int(time.time())
    to_fetch = [
        c for c in candidates.keys()
        if c not in fin_cache or (now_ts - int(fin_cache[c].get("fetchedAt") or 0)) > 86400
    ]

    if to_fetch:
        with ThreadPoolExecutor(max_workers=8) as ex:
            fut_map = {ex.submit(fetch_quality_finance_and_disclosure, c): c for c in to_fetch}
            for f in as_completed(fut_map):
                c = fut_map[f]
                try:
                    fin_cache[c] = f.result()
                except Exception:
                    continue
        try:
            _atomic_write_json(
                QUALITY_CACHE_FILE,
                {"updatedAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "items": fin_cache},
            )
        except Exception:
            pass

    quality_map = {}
    for code, meta in candidates.items():
        fd = fin_cache.get(code)
        if not fd:
            continue
        ann_opm = fd.get("annOpm") or []
        ann_debt = fd.get("annDebt") or []
        qtr_debt = fd.get("qtrDebt") or []
        ann_rev = fd.get("annRev") or []
        ann_op = fd.get("annOp") or []
        qtr_op = fd.get("qtrOp") or []
        dilution = fd.get("dilution")

        conf_opm = [x for x in ann_opm if not x["isEst"]]
        est_opm = [x for x in ann_opm if x["isEst"]]
        latest_conf_opm = conf_opm[-1] if conf_opm else None
        latest_est_opm = est_opm[-1] if est_opm else None
        chosen_opm = latest_conf_opm or latest_est_opm
        op_margin = round(chosen_opm["val"], 1) if chosen_opm else None

        conf_qtr_debt = [x for x in qtr_debt if not x["isEst"]]
        conf_ann_debt = [x for x in ann_debt if not x["isEst"]]
        debt_item = conf_qtr_debt[-1] if conf_qtr_debt else (conf_ann_debt[-1] if conf_ann_debt else None)
        debt_ratio = round(debt_item["val"], 1) if debt_item else None

        conf_rev = [x for x in ann_rev if not x["isEst"]]
        est_rev = [x for x in ann_rev if x["isEst"]]
        rev_growth = _calc_growth(conf_rev[-2]["val"], conf_rev[-1]["val"]) if len(conf_rev) >= 2 else None
        est_rev_growth = _calc_growth(conf_rev[-1]["val"], est_rev[-1]["val"]) if (conf_rev and est_rev) else None

        conf_op = [x for x in ann_op if not x["isEst"]]
        est_op = [x for x in ann_op if x["isEst"]]
        op_growth = None
        if len(conf_op) >= 2 and conf_op[-2]["val"] > 0:
            op_growth = _calc_growth(conf_op[-2]["val"], conf_op[-1]["val"])
        elif conf_op and est_op and conf_op[-1]["val"] > 0:
            op_growth = _calc_growth(conf_op[-1]["val"], est_op[-1]["val"])

        latest_op_eok = (
            conf_op[-1]["val"] if conf_op else (est_op[-1]["val"] if est_op else None)
        )
        conf_qtr_op = [x for x in qtr_op if not x["isEst"]]
        latest_qtr_op = conf_qtr_op[-1]["val"] if conf_qtr_op else None

        # 유동성 계산 (최근 6개월 월평균 거래대금 / 일평균 거래대금)
        m_bars = monthly_by_code.get(code) or []
        monthly_tv_eok = None
        if m_bars:
            rec6 = m_bars[-6:]
            tvs = [float(b[6]) if len(b) > 6 else (b[4] * b[5] / 1e8) for b in rec6]
            monthly_tv_eok = round(sum(tvs) / len(tvs), 1)
        avg_daily_tv = daily_tv_by_code.get(code)
        if avg_daily_tv is None and monthly_tv_eok is not None:
            avg_daily_tv = round(monthly_tv_eok / 20.0, 1)

        is_fin = bool(FINANCE_SECTOR_RE.search(f"{meta['sectorMajor']} {meta['sector']} {meta['name']}"))

        # 우량주 안전장치 (위험 공시 · 저유동성 일평균 5억 미만 · 비금융 초고부채 300%↑ 차단)
        safety_reasons = []
        if dilution:
            safety_reasons.append(f"공시주의({dilution})")
        if avg_daily_tv is not None and avg_daily_tv < 5.0:
            safety_reasons.append(f"저유동성(일평균 {avg_daily_tv:.1f}억)")
        if not is_fin and debt_ratio is not None and debt_ratio > 300:
            safety_reasons.append(f"초고부채({debt_ratio}%)")
        safety_excluded = len(safety_reasons) > 0

        # 3개년 영업이익률 시계열
        m3_raw = conf_opm[-3:] if len(conf_opm) >= 3 else (conf_opm + est_opm)[-3:]
        opm3 = [round(x["val"], 1) for x in m3_raw]
        has3 = len(opm3) == 3
        all3_ge10 = has3 and all(v >= 10.0 for v in opm3)
        consec_up = has3 and opm3[0] < opm3[1] < opm3[2]
        overall_up = has3 and opm3[2] > opm3[0]
        not_shrinking = rev_growth is None or rev_growth >= 0 or (est_rev_growth is not None and est_rev_growth >= 0)

        recent_hi_margin = (
            (latest_conf_opm is not None and latest_conf_opm["val"] >= 10.0)
            or (latest_est_opm is not None and latest_est_opm["val"] >= 10.0)
        )
        is_growth_turn = (
            recent_hi_margin
            and (latest_op_eok is None or latest_op_eok > 0)
            and (
                (rev_growth is not None and rev_growth >= 20.0)
                or (est_rev_growth is not None and est_rev_growth >= 20.0)
                or (op_growth is not None and op_growth >= 20.0)
            )
        )

        if safety_excluded:
            bc_tier = None
        elif all3_ge10 and consec_up and not_shrinking:
            bc_tier = "super"
        elif all3_ge10 and overall_up:
            bc_tier = "bluechip"
        elif is_growth_turn:
            bc_tier = "growth_turnaround"
        else:
            bc_tier = None

        entry = {
            "tier": bc_tier,
            "opm": op_margin,
            "opEok": round(latest_op_eok, 1) if latest_op_eok is not None else None,
            "opm3": opm3,
            "debt": debt_ratio,
            "revG": rev_growth,
            "estRevG": est_rev_growth,
            "isFin": is_fin,
            "tvD": avg_daily_tv,
            "tvM": monthly_tv_eok,
            "dil": dilution,
            "safeEx": safety_excluded,
            "safeReas": safety_reasons,
        }

        # 연봉눌림 실전 매뉴얼 (S급/A급/제외 + 2분할 매수 · +20% 익절 · -15% 월봉종가 손절)
        if meta.get("isYearlyPb"):
            yp_ex = []
            is_ann_def = (latest_op_eok is not None and latest_op_eok <= 0) or (op_margin is not None and op_margin <= 0)
            is_both_def = is_ann_def and (latest_qtr_op is None or latest_qtr_op <= 0)
            if is_ann_def or (latest_op_eok is None and latest_qtr_op is not None and latest_qtr_op <= 0):
                if is_both_def or (op_margin is not None and op_margin < 0):
                    yp_ex.append(f"영업적자({round(latest_op_eok)}억)" if latest_op_eok is not None else f"적자({op_margin}%)")
            if dilution:
                yp_ex.append(f"공시주의({dilution})")
            if (monthly_tv_eok is not None and monthly_tv_eok < 25) and (avg_daily_tv is None or avg_daily_tv < 1.2):
                yp_ex.append(f"유동성부족(월 {monthly_tv_eok}억)")
            if not is_fin and debt_ratio is not None and debt_ratio > 400:
                yp_ex.append(f"과다부채({round(debt_ratio)}%)")

            drop_pct = float(meta.get("yearlyDropPct") or 0.0)
            cur_price = int(meta.get("yearlyClose") or 0)
            yp_tier = "EXCLUDE" if yp_ex else ("S" if drop_pct <= -20.0 else "A")

            # 당해 최저 월봉 이후 첫 월봉 양봉 종가 탐색
            cur_ym_prefix = y_max * 100
            cur_year_m = [b for b in m_bars if cur_ym_prefix <= int(b[0]) < (y_max + 1) * 100]
            first_green = None
            if cur_year_m:
                low_idx = 0
                for idx_m in range(1, len(cur_year_m)):
                    if cur_year_m[idx_m][4] <= cur_year_m[low_idx][4]:
                        low_idx = idx_m
                for idx_m in range(low_idx, len(cur_year_m)):
                    if cur_year_m[idx_m][4] > cur_year_m[idx_m][1]:
                        first_green = cur_year_m[idx_m]
                        break
                if cur_price <= 0:
                    cur_price = int(cur_year_m[-1][4])

            buy1 = max(1, round(first_green[4] if first_green else cur_price))
            buy2 = max(1, round(buy1 * 0.9))
            avg_buy = max(1, round(2.0 / (1.0 / buy1 + 1.0 / buy2)))
            target20 = round(avg_buy * 1.2)
            single_tp = round(buy1 * 1.2)
            stop15 = round(avg_buy * 0.85)
            g_lbl = f"{str(first_green[0])[:4]}.{str(first_green[0])[4:6]} 양봉" if first_green else None

            if cur_price <= stop15:
                act_st, act_lbl = "STOP_BROKEN", "🛑 -15% 손절선 하회"
            elif first_green and cur_price >= single_tp:
                act_st, act_lbl = "TARGET_HIT", "🎯 +20% 익절권 도달"
            elif first_green and cur_price <= buy2 * 1.03:
                act_st, act_lbl = "BUY2_ZONE", "🔥 2차 분할매수 구간"
            elif first_green:
                act_st, act_lbl = "BUY1_READY", f"🟢 1차 적기 ({g_lbl})"
            else:
                act_st, act_lbl = "WAIT_GREEN", "⏳ 첫 월봉양봉 대기"

            entry.update({
                "ypTier": yp_tier,
                "ypEx": yp_ex,
                "ypBuy1": buy1,
                "ypBuy2": buy2,
                "ypAvg": avg_buy,
                "ypTp": target20,
                "ypSl": stop15,
                "ypAct": act_st,
                "ypLbl": act_lbl,
            })

        quality_map[code] = entry

    return quality_map


def enrich_tracka_daily_stocks(ds, sector_catalog=None):
    """
    Track-A Daily Extension (500억+):
    For stocks in monthlyArchive that triggered a >=9x / >=300억 / 60-MA monthly base candle (2025.01~latest)
    and are NOT yet in ds['stocks'], fetch 240-day daily candles and add any stock that had a
    >=500억 bullish breakout (+7% body or +7% dayChangePct) in the last 80 trading days.
    """
    existing_codes = {s["code"] for s in (ds.get("stocks") or [])}
    monthly_archive = ds.get("monthlyArchive") or []
    base60_missing = []
    for item in monthly_archive:
        if item.get("type") and item["type"] != "COMMON":
            continue
        code = item.get("code")
        if not code or code in existing_codes:
            continue
        bars = item.get("bars") or []
        all_closes = item.get("allClosesForMa") or [b[4] for b in bars]
        if len(all_closes) < len(bars):
            all_closes = [b[4] for b in bars]
        offset = len(all_closes) - len(bars)
        has_base60 = False
        for idx in range(12, len(bars)):
            if bars[idx][0] < 202501:
                continue
            g = offset + idx
            if g < 60 or g >= len(all_closes):
                continue
            ym, o, h, l, c, vol, tv = bars[idx]
            if c <= o or o <= 0 or tv < 300.0:
                continue
            avg12 = sum(bars[k][6] for k in range(idx - 12, idx)) / 12.0
            if avg12 <= 0 or (tv / avg12) < 9.0:
                continue
            ma60_0 = sum(all_closes[g - 59 : g + 1]) / 60.0
            ma60_1 = sum(all_closes[g - 60 : g]) / 60.0
            if all_closes[g - 1] <= ma60_1 and c > ma60_0:
                has_base60 = True
                break
        if has_base60:
            base60_missing.append(item)

    if not base60_missing:
        return 0

    if sector_catalog is None:
        sector_catalog = build_or_load_sector_theme_catalog(force_rebuild=False)

    def _fetch_one(item):
        code = item["code"]
        rows = fetch_stock_pages(code, page_list=[1, 2, 3, 4], page_size=60)
        if len(rows) < 20:
            return None
        series = [rows[d] for d in sorted(rows.keys())]
        recent80 = series[-80:]
        has_500_bo = any(
            b["tradingValue"] >= 500.0
            and b["close"] > b["open"]
            and b["open"] > 0
            and ((((b["close"] - b["open"]) / b["open"]) * 100.0 >= 7.0) or b.get("dayChangePct", 0.0) >= 7.0)
            for b in recent80
        )
        if not has_500_bo:
            return None
        fin = fetch_annual_revenue_info(code) or {}
        op_p = fin.get("opProfitEok")
        cat_info = sector_catalog.get(code, {})
        s_major, s_sub, s_label = classify_2tier_sector(
            code, item["name"], cat_info.get("industry", ""), cat_info.get("themes", [])
        )
        return {
            "code": code,
            "name": item["name"],
            "market": item.get("market", "KOSDAQ"),
            "type": "COMMON",
            "sector": s_label,
            "sectorMajor": s_major,
            "sectorSub": s_sub,
            "themes": (cat_info.get("themes") or [])[:5],
            "group": s_major,
            "revenueEok": fin.get("revenueEok"),
            "revenueYear": fin.get("revenueYear"),
            "opProfitEok": op_p,
            "profit": True if op_p is None else (op_p >= 0),
            "fromTrackA": True,
            "series": series,
        }

    added = 0
    with ThreadPoolExecutor(max_workers=20) as ex:
        futs = [ex.submit(_fetch_one, it) for it in base60_missing]
        for f in as_completed(futs):
            try:
                obj = f.result()
                if obj:
                    ds["stocks"].append(obj)
                    added += 1
            except Exception:
                continue
    return added


def enrich_cached_tracka():
    """Enrich live_market_data.json with Track-A (500억+ daily) BASE60 stocks + refreshed qualityMap (with opEok)."""
    if not os.path.exists(CACHE_FILE):
        return collect_live_dataset()
    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
        ds = json.load(fp)
    catalog = build_or_load_sector_theme_catalog(force_rebuild=False)
    added = enrich_tracka_daily_stocks(ds, catalog)
    ds["qualityMap"] = build_quality_map_for_dataset(ds, force_rebuild=False)
    _atomic_write_json(CACHE_FILE, ds)
    return ds, added


def _parse_naver_signed_int(val):
    if val is None:
        return 0
    s = str(val).replace(",", "").replace("+", "").strip()
    if not s or s == "-":
        return 0
    try:
        return int(float(s))
    except Exception:
        return 0


def fetch_tradeplan_supply_and_disclosure(code):
    """Fetch 5-day Foreign/Institution net buy (억원) + fresh 6-month risk disclosure check from Naver mobile API."""
    frgn_eok = 0.0
    org_eok = 0.0
    frgn_days = 0
    org_days = 0
    as_of = ""
    has_trend = False

    try:
        integ = naver_get_json(f"/api/stock/{code}/integration", retries=1)
        trends = integ.get("dealTrendInfos") if isinstance(integ, dict) else None
        if isinstance(trends, list) and len(trends) > 0:
            has_trend = True
            raw_dt = str(trends[0].get("bizdate") or "")
            if len(raw_dt) == 8:
                as_of = f"{raw_dt[:4]}-{raw_dt[4:6]}-{raw_dt[6:8]}"
            for row in trends[:5]:
                px = _parse_naver_signed_int(row.get("closePrice"))
                fq = _parse_naver_signed_int(row.get("foreignerPureBuyQuant"))
                oq = _parse_naver_signed_int(row.get("organPureBuyQuant"))
                if px > 0:
                    frgn_eok += (fq * px) / 1e8
                    org_eok += (oq * px) / 1e8
                if fq > 0:
                    frgn_days += 1
                if oq > 0:
                    org_days += 1
    except Exception:
        pass

    disc_risk = None
    latest_disc = ""
    disc_checked = datetime.now().strftime("%Y-%m-%d")
    try:
        disc_list = naver_get_json(f"/api/stock/{code}/disclosure?pageSize=12&page=1", retries=1)
        if isinstance(disc_list, list):
            if len(disc_list) > 0:
                t0 = str(disc_list[0].get("title") or "").strip()
                d0 = str(disc_list[0].get("datetime") or "")[:10]
                if t0:
                    latest_disc = f"{t0[:36]} ({d0})" if d0 else t0[:36]
            cutoff_ts = time.time() - 180 * 86400
            for it in disc_list:
                title = str(it.get("title") or "")
                if not title or "철회" in title:
                    continue
                dt_str = str(it.get("datetime") or "")
                if len(dt_str) >= 10:
                    try:
                        dt_ts = datetime.strptime(dt_str[:10], "%Y-%m-%d").timestamp()
                        if dt_ts < cutoff_ts:
                            continue
                    except Exception:
                        pass
                for pat, label in DILUTION_PATTERNS:
                    if pat.search(title):
                        d_short = dt_str[:10] if len(dt_str) >= 10 else ""
                        disc_risk = f"{label}({d_short})" if d_short else label
                        break
                if disc_risk:
                    break
    except Exception:
        pass

    frgn_eok = round(frgn_eok, 1)
    org_eok = round(org_eok, 1)
    return {
        "hasTrend": has_trend,
        "asOf": as_of or disc_checked,
        "frgn5Eok": frgn_eok,
        "org5Eok": org_eok,
        "net5Eok": round(frgn_eok + org_eok, 1),
        "dualBuy": bool(has_trend and frgn_eok > 0 and org_eok > 0),
        "dualSell": bool(has_trend and frgn_eok < 0 and org_eok < 0),
        "frgnDays": frgn_days,
        "orgDays": org_days,
        "discClean": disc_risk is None,
        "discRisk": disc_risk,
        "latestDisc": latest_disc,
        "discChecked": disc_checked,
    }


def build_tradeplan_intel_for_dataset(ds):
    """Build fresh 5-day Foreign/Institution supply + 6-month disclosure check for Trade Plan candidates."""
    y_max = int(ds.get("yearlyMaxYear") or datetime.now().year)
    target_codes = set()

    # 1) 최신 연도 연봉 눌림 보통주 (작년 시가 지지)
    for item in ds.get("yearlyArchive") or []:
        if item.get("type") != "COMMON":
            continue
        bars = item.get("bars") or []
        if len(bars) < 2 or bars[-1][0] != y_max:
            continue
        if bars[-1][4] < bars[-1][1] and bars[-1][4] >= bars[-2][1]:
            ev_pb = evaluate_yearly_pullback_bars(bars)
            if ev_pb is not None:
                target_codes.add(item["code"])

    # 2) 월봉 9배·60선 + 일봉 후보 (트랙A / 4박자 대상)
    m_codes = {m.get("code") for m in (ds.get("monthlyArchive") or []) if m.get("type") == "COMMON"}
    for s in ds.get("stocks") or []:
        code = s.get("code")
        if code and (code in m_codes or s.get("type", "COMMON") == "COMMON"):
            if code in m_codes:
                target_codes.add(code)

    result = {}
    if not target_codes:
        return result

    with ThreadPoolExecutor(max_workers=10) as ex:
        fut_map = {ex.submit(fetch_tradeplan_supply_and_disclosure, c): c for c in sorted(target_codes)}
        for fut in as_completed(fut_map):
            c = fut_map[fut]
            try:
                result[c] = fut.result()
            except Exception:
                pass
    return result


def enrich_cached_tradeplan():
    """Refresh tradePlanIntel (5-day investor supply + fresh disclosure check) inside live_market_data.json."""
    if not os.path.exists(CACHE_FILE):
        return collect_live_dataset()
    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
        ds = json.load(fp)
    ds["tradePlanIntel"] = build_tradeplan_intel_for_dataset(ds)
    _atomic_write_json(CACHE_FILE, ds)
    return ds


def enrich_cached_quality(force_rebuild=False):
    """Build/update qualityMap inside existing live_market_data.json."""
    if not os.path.exists(CACHE_FILE):
        return collect_live_dataset()
    with open(CACHE_FILE, "r", encoding="utf-8") as fp:
        ds = json.load(fp)
    ds["qualityMap"] = build_quality_map_for_dataset(ds, force_rebuild=force_rebuild)
    _atomic_write_json(CACHE_FILE, ds)
    return ds


def main():
    import sys
    if "--enrich-tradeplan" in sys.argv:
        t0 = time.time()
        ds = enrich_cached_tradeplan()
        tpi = ds.get("tradePlanIntel") or {}
        dual = sum(1 for v in tpi.values() if v.get("dualBuy"))
        risk = sum(1 for v in tpi.values() if not v.get("discClean"))
        print(f"[OK] Enriched tradePlanIntel ({len(tpi)} stocks: dualBuy={dual}, discRisk={risk}) in {time.time()-t0:.1f}s")
        return
    if "--enrich-tracka" in sys.argv:
        t0 = time.time()
        ds, added = enrich_cached_tracka()
        print(f"[OK] Track-A daily enrichment: added {added} BASE60 (500억+) stocks -> total {len(ds.get('stocks', []))} stocks, qualityMap={len(ds.get('qualityMap', {}))} in {time.time()-t0:.1f}s")
        return
    if "--enrich-quality" in sys.argv:
        t0 = time.time()
        ds = enrich_cached_quality(force_rebuild=("--force" in sys.argv))
        qm = ds.get("qualityMap") or {}
        bc = sum(1 for v in qm.values() if v.get("tier"))
        sup = sum(1 for v in qm.values() if v.get("tier") == "super")
        grw = sum(1 for v in qm.values() if v.get("tier") == "growth_turnaround")
        yps = sum(1 for v in qm.values() if v.get("ypTier") == "S")
        print(f"[OK] Enriched qualityMap ({len(qm)} stocks: super={sup}, growth={grw}, totalBlueChip={bc}, ypTierS={yps}) in {time.time()-t0:.1f}s")
        return
    if "--enrich-monthly" in sys.argv:
        t0 = time.time()
        ds = enrich_cached_monthly(force_rebuild=("--force" in sys.argv))
        ma = ds.get("monthlyArchive", [])
        print(f"[OK] Scanned {ds.get('monthlyScannedTotal')} stocks -> {len(ma)} monthly 20-MA archive items (latest {ds.get('monthlyMaxYm')}) in {time.time()-t0:.1f}s")
        return
    if "--enrich-kospi-ohlc" in sys.argv:
        t0 = time.time()
        ds = enrich_cached_kospi_ohlc()
        print(f"[OK] Enriched {len(ds.get('kospiOhlc', []))} KOSPI OHLC candles in {time.time()-t0:.2f}s")
        return
    if "--enrich-yearly" in sys.argv:
        t0 = time.time()
        ds = enrich_cached_yearly(force_rebuild=("--force" in sys.argv))
        ya = ds.get("yearlyArchive", [])
        print(f"[OK] Scanned {ds.get('yearlyScannedTotal')} items -> {len(ya)} multi-year archive items ({ds.get('yearlyMinYear')}~{ds.get('yearlyMaxYear')}) in {time.time()-t0:.1f}s")
        return
    if "--enrich-sectors" in sys.argv:
        t0 = time.time()
        ds = enrich_cached_sectors()
        print(f"[OK] Enriched 2-tier sectors for {len(ds['stocks'])} stocks in {time.time()-t0:.1f}s")
        return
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
    if "--no-browser" not in sys.argv:
        import webbrowser
        threading.Timer(0.4, lambda: webbrowser.open(f"http://localhost:{port}")).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n서버를 종료합니다.")
        server.server_close()


if __name__ == "__main__":
    main()
