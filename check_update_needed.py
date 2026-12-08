#!/usr/bin/env python3
"""KOSPI RS 자동 갱신 필요 여부 판정기 (GitHub Actions · Windows 보충 스크립트 공용).

출력(한 줄): STATUS|KRX최근거래일|저장된최신일
  NEED_UPDATE : 새 거래일 데이터가 아직 저장되지 않음 -> 수집 필요
  UP_TO_DATE  : 이미 최신 거래일 (주말/공휴일/휴장일 포함) -> 스킵
  WAIT_CLOSE  : 오늘이 거래일이지만 장 마감(15:50) 전 -> 대기
  UNKNOWN     : 네이버 지수 API 조회 실패 -> 이번 회차는 판정 불가(다음 회차 재시도)

주말·공휴일·임시휴장은 달력이 아니라 'KOSPI 지수의 실제 최근 거래일'로 판정하므로
별도의 휴장일 목록 관리가 필요 없다. 항상 종료코드 0으로 끝난다.
"""
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_FILE = os.path.join(BASE_DIR, "live_market_data.json")
INDEX_URL = "https://m.stock.naver.com/api/index/KOSPI/price?pageSize=1&page=1"
CLOSE_HOUR, CLOSE_MINUTE = 15, 50  # 정규장 마감 + 종가단일가 이후


def fetch_krx_last_trading_date(timeout=10, retries=3):
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(INDEX_URL, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                arr = json.loads(resp.read().decode("utf-8"))
            if isinstance(arr, list) and arr:
                d = str(arr[0].get("localTradedAt", "")).strip()[:10]
                if len(d) == 10 and d[4] == "-" and d[7] == "-":
                    return d
        except Exception as e:  # noqa: BLE001
            last_err = e
        time.sleep(1.5 * (attempt + 1))
    sys.stderr.write(f"[check_update_needed] KRX date fetch failed: {last_err}\n")
    return ""


def read_saved_date(path=DATA_FILE):
    try:
        with open(path, "r", encoding="utf-8") as fp:
            dates = json.load(fp).get("dates") or []
        return str(dates[-1]).strip() if dates else ""
    except Exception:  # noqa: BLE001
        return ""


def decide(krx_date, saved_date, now_kst):
    """순수 함수: (KRX 최근 거래일, 저장 최신일, 현재 KST) -> 상태 문자열."""
    if not krx_date:
        return "UNKNOWN"
    today = now_kst.strftime("%Y-%m-%d")
    before_close = (now_kst.hour, now_kst.minute) < (CLOSE_HOUR, CLOSE_MINUTE)
    if krx_date == today and before_close:
        return "WAIT_CLOSE"
    if not saved_date or krx_date > saved_date:
        return "NEED_UPDATE"
    return "UP_TO_DATE"


def main():
    now = datetime.now(KST)
    krx = fetch_krx_last_trading_date()
    saved = read_saved_date()
    print(f"{decide(krx, saved, now)}|{krx}|{saved}")


if __name__ == "__main__":
    main()
