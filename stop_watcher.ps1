# Stops the watcher (the scheduled task will restart it within 5 minutes unless you disable it first:
#   schtasks /change /tn "Market Watcher" /disable ; schtasks /change /tn "Market Watcher Logon" /disable)
Get-CimInstance Win32_Process -Filter "Name like 'python%'" | Where-Object { $_.CommandLine -like '*market-watcher*watcher.py*' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force; "stopped $($_.ProcessId)" }
