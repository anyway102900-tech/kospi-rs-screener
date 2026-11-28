@echo off
chcp 65001 > nul
title KOSPI RS 주도주 검색기 (실제 시세 자동 연동)
cd /d "%~dp0"
echo.
echo  ==============================================================
echo   KOSPI RS 주도주 검색기 서버를 시작합니다... (무료 실데이터)
echo   잠시 후 브라우저가 자동으로 열립니다.
echo  ==============================================================
echo.
start "" "http://localhost:8090"
python live_server.py
pause
