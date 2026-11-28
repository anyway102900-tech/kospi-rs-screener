@echo off
chcp 65001 > nul
title KOSPI RS 주도주 검색기 - 최신 시세 수집 및 인터넷(GitHub Pages) 업데이트
cd /d "%~dp0"
echo.
echo  ==============================================================
echo   1. 코스피·코스닥 전종목(4개월+매출액) 최신 시세 수집 중...
echo  ==============================================================
python live_server.py --fetch-only
if errorlevel 1 (
  echo [오류] 시세 수집에 실패했습니다.
  pause
  exit /b 1
)
echo.
echo  ==============================================================
echo   2. 인터넷 배포 페이지(GitHub Pages)에 최신 시세 반영 중...
echo  ==============================================================
git add live_market_data.json index.html kospi_rs_3.html
git commit -m "Update live market data"
git push origin main
echo.
echo  [완료] 약 30초 후 인터넷 주소(PC/모바일)에 최신 시세가 반영됩니다!
echo  https://anyway102900-tech.github.io/kospi-rs-screener/
echo.
pause
