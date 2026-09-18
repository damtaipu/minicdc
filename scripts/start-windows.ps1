param(
  [string]$Exe = ".\mini-cdc.exe",
  [string]$Config = ".\config.yaml",
  [string]$LogDir = ".\logs"
)

New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$stdout = Join-Path $LogDir "mini-cdc.out.log"
$stderr = Join-Path $LogDir "mini-cdc.err.log"

$p = Start-Process -FilePath $Exe `
  -ArgumentList "--config", $Config `
  -RedirectStandardOutput $stdout `
  -RedirectStandardError $stderr `
  -PassThru

$p.Id | Set-Content ".\mini-cdc.pid"
Write-Host "mini-cdc iniciado. PID=$($p.Id)"
Write-Host "Health: http://127.0.0.1:8081/health"
Write-Host "Ready:  http://127.0.0.1:8081/ready"
