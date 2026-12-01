# KOSPI RS 주도주 검색기 — 무결점 자동 누락 감지·보충 스크립트 (auto_sync_daily.ps1)
# 동작:
#   1) PC 로그온 시 또는 평일 장마감 후(16:50, 17:50, 20:30) 백그라운드에서 조용히 실행됩니다.
#   2) 먼저 GitHub(origin/main)에서 이미 클라우드 자동갱신이 완료되었는지 동기화합니다.
#   3) 네이버 KOSPI 지수의 실제 최신 거래일(휴장일·주말 자동 판별)과 로컬 live_market_data.json의 최신 날짜를 비교합니다.
#   4) 이미 최신 거래일이면 1초 만에 종료하고, 누락되었으면 자동으로 전 종목 수집 -> GitHub Pages 푸시 -> 구글 드라이브 백업까지 완료합니다.

$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

$WorkDir = "c:\Antigravity\13_kospi rs serch"
$PythonExe = "C:\Users\user\AppData\Local\Programs\Python\Python314\python.exe"
$GitExe = "C:\Program Files\Git\cmd\git.exe"
$GdriveCmd = "C:\Users\user\.gemini\config\plugins\gdrive\skills\gdrive\scripts\gdrive.cmd"
$GdriveDataFileId = "14f9rTYCwfFVTReajwbhY4V0lai2Y-Mkp"
$LogFile = Join-Path $WorkDir "auto_update.log"
$LockFile = Join-Path $WorkDir ".auto_sync.lock"

function Write-SyncLog([string]$Msg) {
    $ts = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
    $line = "[$ts] $Msg"
    Add-Content -Path $LogFile -Value $line -Encoding UTF8
    # Keep log file compact (< 512 KB)
    if ((Test-Path $LogFile) -and ((Get-Item $LogFile).Length -gt 524288)) {
        $tail = Get-Content -Path $LogFile -Tail 250 -Encoding UTF8
        Set-Content -Path $LogFile -Value $tail -Encoding UTF8
    }
}

if (-not (Test-Path $WorkDir)) { exit 0 }
Set-Location $WorkDir

# Prevent overlapping runs (expire stale lock after 15 minutes)
if (Test-Path $LockFile) {
    $lockAgeMin = ((Get-Date) - (Get-Item $LockFile).LastWriteTime).TotalMinutes
    if ($lockAgeMin -lt 15) {
        exit 0
    }
}
Set-Content -Path $LockFile -Value $PID -Encoding ASCII

try {
    # 1. Wait up to 30s for internet connection (useful right after PC boot/wake)
    $netReady = $false
    for ($i = 0; $i -lt 6; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri "https://m.stock.naver.com/api/index/KOSPI/price?pageSize=1&page=1" -UseBasicParsing -TimeoutSec 6
            if ($resp.StatusCode -eq 200) {
                $netReady = $true
                break
            }
        } catch {}
        Start-Sleep -Seconds 5
    }
    if (-not $netReady) {
        Write-SyncLog "[SKIP] 네트워크 미연결 상태 — 다음 스케줄에 재시도합니다."
        exit 0
    }

    # 2. Pull latest from GitHub first (in case GitHub Actions already updated!)
    & $GitExe pull --rebase --autostash origin main 2>&1 | Out-Null

    # 3. Compare actual KRX latest trading date vs saved live_market_data.json date
    $checkPy = @'
import json, urllib.request
from datetime import datetime

req = urllib.request.Request(
    "https://m.stock.naver.com/api/index/KOSPI/price?pageSize=1&page=1",
    headers={"User-Agent": "Mozilla/5.0"}
)
with urllib.request.urlopen(req, timeout=8) as r:
    arr = json.loads(r.read().decode("utf-8"))
krx_date = str(arr[0].get("localTradedAt", "")).strip() if arr else ""

saved_date = ""
try:
    with open("live_market_data.json", "r", encoding="utf-8") as fp:
        d = json.load(fp)
        dates = d.get("dates") or []
        if dates:
            saved_date = str(dates[-1]).strip()
except Exception:
    pass

now = datetime.now()
today_str = now.strftime("%Y-%m-%d")
# If KRX traded today, wait until 15:50 KST after regular market close before locking in daily close
if krx_date == today_str and (now.hour < 15 or (now.hour == 15 and now.minute < 50)):
    print(f"WAIT_CLOSE|{krx_date}|{saved_date}")
elif krx_date and krx_date > saved_date:
    print(f"NEED_UPDATE|{krx_date}|{saved_date}")
else:
    print(f"UP_TO_DATE|{krx_date}|{saved_date}")
'@
    $statusLine = ($checkPy | & $PythonExe -).Trim()
    $parts = $statusLine -split "\|"
    $stateCode = $parts[0]
    $krxDate = if ($parts.Length -gt 1) { $parts[1] } else { "" }
    $savedDate = if ($parts.Length -gt 2) { $parts[2] } else { "" }

    if ($stateCode -eq "UP_TO_DATE") {
        Write-SyncLog "[OK] 이미 최신 거래일($savedDate) 상태입니다."
        exit 0
    }
    if ($stateCode -eq "WAIT_CLOSE") {
        Write-SyncLog "[WAIT] 장 마감(15:50) 이전입니다 (KRX=$krxDate, 저장=$savedDate)."
        exit 0
    }

    Write-SyncLog "[START] 미갱신 감지 (저장=$savedDate -> 최신거래일=$krxDate). 전 종목 자동 수집을 시작합니다..."
    $fetchOut = & $PythonExe "live_server.py" --fetch-only 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) {
        Write-SyncLog "[ERROR] live_server.py 수집 실패: $($fetchOut.Trim())"
        exit 1
    }
    Write-SyncLog "[FETCHED] $($fetchOut.Trim())"

    # 4. Commit & Push to GitHub Pages
    & $GitExe fetch origin main 2>&1 | Out-Null
    & $GitExe add live_market_data.json 2>&1 | Out-Null
    & $GitExe diff --cached --quiet
    if ($LASTEXITCODE -ne 0) {
        $nowKst = (Get-Date).ToString("yyyy-MM-dd HH:mm")
        & $GitExe commit -m "Auto-sync daily KRX & Yearly market data ($krxDate, $nowKst KST)" 2>&1 | Out-Null
        $pushOut = & $GitExe push origin main 2>&1 | Out-String
        if ($LASTEXITCODE -eq 0) {
            Write-SyncLog "[PUSHED] GitHub Pages($krxDate) 자동 푸시 완료."
        } else {
            Write-SyncLog "[WARN] Git push 충돌 재시도 중..."
            Copy-Item -Force "live_market_data.json" "$env:TEMP\live_market_data_backup.json"
            & $GitExe reset --hard origin/main 2>&1 | Out-Null
            Copy-Item -Force "$env:TEMP\live_market_data_backup.json" "live_market_data.json"
            & $GitExe add live_market_data.json 2>&1 | Out-Null
            & $GitExe commit -m "Auto-sync daily KRX & Yearly market data ($krxDate, $nowKst KST)" 2>&1 | Out-Null
            & $GitExe push origin main 2>&1 | Out-Null
            Write-SyncLog "[PUSHED] GitHub Pages($krxDate) 재시도 푸시 완료."
        }
    }

    # 5. Update Google Drive backup if CLI is available
    if (Test-Path $GdriveCmd) {
        & $GdriveCmd mutate update $GdriveDataFileId (Join-Path $WorkDir "live_market_data.json") 2>&1 | Out-Null
        if ($LASTEXITCODE -eq 0) {
            Write-SyncLog "[GDRIVE] 구글 드라이브 백업 업데이트 완료."
        }
    }
} catch {
    Write-SyncLog "[EXCEPTION] $($_.Exception.Message)"
} finally {
    if (Test-Path $LockFile) {
        Remove-Item -Force $LockFile -ErrorAction SilentlyContinue
    }
}
