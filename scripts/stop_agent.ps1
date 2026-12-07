$stopPath = Join-Path (Split-Path $PSScriptRoot -Parent) "STOP"
Set-Content -Path $stopPath -Value (Get-Date -Format "o") -Encoding UTF8
Write-Host "STOP marker created at $stopPath. Active agent will halt cleanly after current step."
