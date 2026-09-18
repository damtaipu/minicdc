if (-not (Test-Path ".\mini-cdc.pid")) {
  Write-Host "Arquivo mini-cdc.pid não encontrado."
  exit 1
}
$pidValue = Get-Content ".\mini-cdc.pid"
Stop-Process -Id $pidValue -ErrorAction SilentlyContinue
Remove-Item ".\mini-cdc.pid" -ErrorAction SilentlyContinue
Write-Host "mini-cdc finalizado."
