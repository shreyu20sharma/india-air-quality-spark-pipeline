# poll_aqi.ps1 - Ingestion layer (runs on the Windows laptop)
# Polls the Government of India real-time AQI API (data.gov.in, CPCB stations) every few minutes
# and drops each complete snapshot into the folder shared with the Cloudera VM.
# The VM cannot call the API itself (its 2017-era TLS libraries can't reach modern HTTPS sites).
#
# Usage (PowerShell):  powershell -ExecutionPolicy Bypass -File D:\aqi_project\scripts\poll_aqi.ps1
# Put your API key (only the key, one line) in D:\aqi_project\api_key.txt first.
param([int]$IntervalMinutes = 5)

$key      = (Get-Content "D:\aqi_project\api_key.txt" -Raw).Trim()
$resource = "3b01bcb8-0b14-4abf-b6f2-c1bfd384ba69"
$out      = "D:\aqi_project\stream\incoming"
New-Item -ItemType Directory -Force $out | Out-Null
$limit = 1000
$round = 0

while ($true) {
    $round++
    $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
    $part  = Join-Path $out ".part_$stamp"
    $page  = Join-Path $out ".page"
    $offset = 0; $total = 0; $first = $true
    do {
        $url = "https://api.data.gov.in/resource/$resource" + "?api-key=$key&format=csv&limit=$limit&offset=$offset"
        curl.exe -s --ssl-no-revoke -o $page $url
        if ($LASTEXITCODE -ne 0) { Write-Host "  request failed (curl $LASTEXITCODE)" -ForegroundColor Red; break }
        $lines = @(Get-Content $page)
        $rows = $lines.Count - 1
        if ($rows -le 0) { break }
        if ($first) { $lines | Out-File $part -Encoding ascii; $first = $false }
        else        { $lines | Select-Object -Skip 1 | Out-File $part -Append -Encoding ascii }
        $total += $rows; $offset += $limit
    } while ($rows -eq $limit)

    if ($total -gt 0) {
        # rename only when complete, so the VM never picks up a half-written file
        $final = Join-Path $out "live_$stamp.csv"
        Move-Item $part $final -Force
        Write-Host ("[{0}] round {1}: saved {2} rows -> live_{3}.csv" -f (Get-Date -Format "HH:mm:ss"), $round, $total, $stamp) -ForegroundColor Green
    } else {
        Write-Host ("[{0}] round {1}: no data received" -f (Get-Date -Format "HH:mm:ss"), $round) -ForegroundColor Yellow
    }
    Remove-Item $page -ErrorAction SilentlyContinue
    Start-Sleep -Seconds ($IntervalMinutes * 60)
}
