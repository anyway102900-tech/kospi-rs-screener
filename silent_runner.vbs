Set WshShell = CreateObject("WScript.Shell")
WshShell.Run "powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -WindowStyle Hidden -File ""c:\Antigravity\13_kospi rs serch\auto_sync_daily.ps1""", 0, False
