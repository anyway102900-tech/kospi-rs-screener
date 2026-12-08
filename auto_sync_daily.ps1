# KOSPI RS 주도주 검색기 — 무결점 자동 누락 감지·보충 스크립트 (auto_sync_daily.ps1)
# 동작:
#   1) 평일 16:50부터 30분 간격(작업 스케줄러) + PC 로그온 시 백그라운드에서 조용히 실행됩니다.
#   2) 먼저 GitHub(origin/main)와 동기화합니다. (실패해도 코드 파일은 절대 건드리지 않고 데이터 파일만 맞춥니다)
#   3) check_update_needed.py 로 'KOSPI 지수의 실제 최근 거래일'과 저장된 최신일을 비교합니다.
#      (주말·공휴일·임시휴장은 달력이 아니라 실제 거래일로 판정하므로 휴장일 목록이 필요 없습니다)
#   4) NEED_UPDATE 일 때만 전 종목 수집 -> GitHub Pages 푸시까지 수행합니다.
# 안전 원칙: git reset --hard 를 사용하지 않습니다(작업 중이던 미커밋 코드 보호). 커밋은 데이터 파일만 대상으로 합니다.

$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

$WorkDir = "c:\Antigravity\13_kospi rs serch"
$PythonExe = "C:\Users\user\AppData\Local\Programs\Python\Python314\python.exe"
$GitExe = "C:\Program Files\Git\cmd\git.exe"
$DataFile = "live_market_data.json"
$LogFile = Join-Path $WorkDir "auto_update.log"
$LockFile = Join-Path $WorkDir ".auto_sync.lock"

function Write-SyncLog([string]$Msg) {
    $ts = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
    Add-Content -Path $LogFile -Value "[$ts] $Msg" -Encoding UTF8
    if ((Test-Path $LogFile) -and ((Get-Item $LogFile).Length -gt 524288)) {
        $tail = Get-Content -Path $LogFile -Tail 250 -Encoding UTF8
        Set-Content -Path $LogFile -Value $tail -Encoding UTF8
    }
}

function Invoke-Git([string[]]$GitArgs) {
    # stderr 를 예외로 승격시키지 않고 종료코드만 신뢰한다
    $prev = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    & $GitExe @GitArgs 2>&1 | Out-Null
    $code = $LASTEXITCODE
    $ErrorActionPreference = $prev
    return $code
}

if (-not (Test-Path $WorkDir)) { exit 0 }
Set-Location $WorkDir

# 동시 실행 방지 (15분 지난 잠금은 무효)
if (Test-Path $LockFile) {
    $lockAgeMin = ((Get-Date) - (Get-Item $LockFile).LastWriteTime).TotalMinutes
    if ($lockAgeMin -lt 15) { exit 0 }
}
Set-Content -Path $LockFile -Value $PID -Encoding ASCII

try {
    # 1. 인터넷 연결 대기 (부팅/절전 복귀 직후 대비, 최대 30초)
    $netReady = $false
    for ($i = 0; $i -lt 6; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri "https://m.stock.naver.com/api/index/KOSPI/price?pageSize=1&page=1" -UseBasicParsing -TimeoutSec 6
            if ($resp.StatusCode -eq 200) { $netReady = $true; break }
        } catch {}
        Start-Sleep -Seconds 5
    }
    if (-not $netReady) { exit 0 }  # 다음 30분 회차에 재시도

    # 2. 원격과 동기화 (비파괴). pull 이 실패하면 데이터 파일만 원격 최신본으로 맞춘다.
    [void](Invoke-Git @("fetch", "origin", "main"))
    if ((Invoke-Git @("pull", "--rebase", "--autostash", "origin", "main")) -ne 0) {
        [void](Invoke-Git @("rebase", "--abort"))
        [void](Invoke-Git @("restore", "--source=origin/main", "--worktree", "--", $DataFile))
        Write-SyncLog "[INFO] git pull 실패 -> 코드는 그대로 두고 데이터 파일만 원격 최신본으로 동기화했습니다."
    }

    # 3. 갱신 필요 여부 판정 (GitHub Actions 와 동일한 공용 판정기)
    $statusLine = (& $PythonExe "check_update_needed.py" 2>$null | Select-Object -Last 1)
    if (-not $statusLine) { $statusLine = "UNKNOWN||" }
    $parts = $statusLine.Trim() -split "\|"
    $stateCode = $parts[0]
    $krxDate = if ($parts.Length -gt 1) { $parts[1] } else { "" }
    $savedDate = if ($parts.Length -gt 2) { $parts[2] } else { "" }

    if ($stateCode -ne "NEED_UPDATE") {
        # 정상 스킵은 하루 첫 1회만 기록해 30분 간격 실행에도 로그가 폭주하지 않게 한다
        $todayTag = (Get-Date).ToString("yyyy-MM-dd")
        $lastLine = if (Test-Path $LogFile) { (Get-Content $LogFile -Tail 1 -Encoding UTF8) } else { "" }
        if ($lastLine -notmatch "^\[$todayTag .*\[(OK|WAIT|SKIP)\]") {
            $tag = if ($stateCode -eq "UP_TO_DATE") { "OK" } elseif ($stateCode -eq "WAIT_CLOSE") { "WAIT" } else { "SKIP" }
            Write-SyncLog "[$tag] $stateCode (KRX=$krxDate, 저장=$savedDate)"
        }
        exit 0
    }

    Write-SyncLog "[START] 미갱신 감지 (저장=$savedDate -> 최신거래일=$krxDate). 전 종목 자동 수집을 시작합니다..."
    $fetchOut = & $PythonExe "live_server.py" --fetch-only 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0) {
        Write-SyncLog "[ERROR] 수집/검증 실패(기존 정상 데이터 유지, 다음 회차 재시도): $($fetchOut.Trim())"
        exit 1
    }
    Write-SyncLog "[FETCHED] $($fetchOut.Trim())"

    # 4. GitHub Pages 푸시 (데이터 파일만 커밋 / 충돌 시 새 데이터 우선으로 비파괴 리베이스)
    $nowKst = (Get-Date).ToString("yyyy-MM-dd HH:mm")
    [void](Invoke-Git @("add", $DataFile))
    if ((Invoke-Git @("diff", "--cached", "--quiet", "--", $DataFile)) -ne 0) {
        [void](Invoke-Git @("commit", "-m", "Auto-sync daily KRX & Yearly market data ($krxDate, $nowKst KST)", "--", $DataFile))
        if ((Invoke-Git @("push", "origin", "HEAD:main")) -eq 0) {
            Write-SyncLog "[PUSHED] GitHub Pages($krxDate) 자동 푸시 완료."
        } else {
            if ((Invoke-Git @("pull", "--rebase", "-X", "theirs", "--autostash", "origin", "main")) -ne 0) {
                [void](Invoke-Git @("rebase", "--abort"))
                Write-SyncLog "[ERROR] 리베이스 실패 - 로컬 커밋은 보존했고 다음 회차에 재시도합니다."
            } elseif ((Invoke-Git @("push", "origin", "HEAD:main")) -eq 0) {
                Write-SyncLog "[PUSHED] 충돌 해소(비파괴) 후 GitHub Pages($krxDate) 푸시 완료."
            } else {
                Write-SyncLog "[ERROR] GitHub 푸시 실패 - 다음 회차에 재시도합니다."
            }
        }
    }
    # 참고: 구글 드라이브 백업은 Windows 작업에서는 인증 토큰을 받을 수 없어 수행하지 않습니다.
    #       (Antigravity 에이전트 실행 시 함께 갱신됩니다. 웹앱 배포에는 영향 없음)
} catch {
    Write-SyncLog "[EXCEPTION] $($_.Exception.Message)"
} finally {
    if (Test-Path $LockFile) { Remove-Item -Force $LockFile -ErrorAction SilentlyContinue }
}
