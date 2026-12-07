param(
    [int]$Port = 9222,
    [string]$ProfileDir = "$PSScriptRoot\..\profiles\r123_chrome_cdp"
)

$candidates = @(
    "$env:ProgramFiles\Google\Chrome\Application\chrome.exe",
    "${env:ProgramFiles(x86)}\Google\Chrome\Application\chrome.exe",
    "$env:LocalAppData\Google\Chrome\Application\chrome.exe"
)
$chrome = $candidates | Where-Object { Test-Path $_ } | Select-Object -First 1
if (-not $chrome) {
    Write-Error "Google Chrome executable not found."
    exit 1
}

New-Item -ItemType Directory -Force -Path $ProfileDir | Out-Null
Write-Host "Starting dedicated Chrome CDP profile on http://127.0.0.1:$Port"
Start-Process -FilePath $chrome -ArgumentList @(
    "--remote-debugging-port=$Port",
    "--user-data-dir=`"$ProfileDir`"",
    "--disable-notifications",
    "--deny-permission-prompts",
    "--no-first-run",
    "--no-default-browser-check"
)
