@echo off
chcp 65001 > nul
title KOSPI RS Screener (Live Server)
cd /d "%~dp0"
echo.
echo  ==============================================================
echo   KOSPI RS 주도주 검색기 로컬 서버를 시작합니다...
echo   서버 준비 직후 브라우저(http://localhost:8090)가 자동으로 열립니다.
echo  ==============================================================
echo.
python live_server.py
pause
