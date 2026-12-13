<#
.SYNOPSIS
  Benchmark chatbot read endpoints against a local CMS (default https://localhost:64005).
  Reports p50 / p95 latency per endpoint (server-side wall from client).

.EXAMPLE
  .\Scripts\chatbot_latency_benchmark.ps1 -BaseUrl https://localhost:64005 -ApiKey YOUR_READ_KEY -Iterations 30
#>
param(
    [string]$BaseUrl = "https://localhost:64005",
    [string]$ApiKey = $env:CHATBOT_API_KEY,
    [int]$Iterations = 25,
    [string]$Plate = "61C12345",
    [string]$PhoneLast4 = "4567"
)

if ([string]::IsNullOrWhiteSpace($ApiKey)) {
    Write-Error "Pass -ApiKey or set CHATBOT_API_KEY"
    exit 1
}

Add-Type @"
using System.Net;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
public static class TrustAll {
  public static bool Callback(object s, X509Certificate c, X509Chain ch, SslPolicyErrors e) { return true; }
}
"@
[System.Net.ServicePointManager]::ServerCertificateValidationCallback = [TrustAll]::Callback

$headers = @{ "X-Api-Key" = $ApiKey }
$endpoints = @(
    @{ Name = "driver/my-vehicle"; Path = "/api/chatbot/driver/my-vehicle?plate=$Plate&phoneLast4=$PhoneLast4" },
    @{ Name = "driver/queue-position"; Path = "/api/chatbot/driver/queue-position?plate=$Plate&phoneLast4=$PhoneLast4" },
    @{ Name = "driver/call-status"; Path = "/api/chatbot/driver/call-status?plate=$Plate&phoneLast4=$PhoneLast4" },
    @{ Name = "driver/inspection"; Path = "/api/chatbot/driver/inspection?plate=$Plate&phoneLast4=$PhoneLast4" },
    @{ Name = "info/registration-rules"; Path = "/api/chatbot/info/registration-rules" },
    @{ Name = "troughs/board"; Path = "/api/chatbot/troughs/board" },
    @{ Name = "weighing/exceptions"; Path = "/api/chatbot/weighing/exceptions" },
    @{ Name = "inspections/expiring"; Path = "/api/chatbot/inspections/expiring?days=7" },
    @{ Name = "obd/daily"; Path = "/api/chatbot/obd/daily" },
    @{ Name = "stats/summary"; Path = "/api/chatbot/stats/summary" },
    @{ Name = "lookups/VEHICLE_STATUS"; Path = "/api/chatbot/lookups/VEHICLE_STATUS" }
)

function Get-Percentile([double[]]$values, [double]$p) {
    $sorted = $values | Sort-Object
    if ($sorted.Count -eq 0) { return $null }
    $idx = [Math]::Ceiling($p * $sorted.Count) - 1
    if ($idx -lt 0) { $idx = 0 }
    return $sorted[$idx]
}

Write-Host "Benchmark $BaseUrl — $Iterations iterations (budget p95 <= 300 ms)"
Write-Host ("{0,-28} {1,8} {2,8} {3,8}" -f "Endpoint", "p50", "p95", "max")

foreach ($ep in $endpoints) {
    $samples = New-Object System.Collections.Generic.List[double]
    for ($i = 0; $i -lt $Iterations; $i++) {
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        try {
            $null = Invoke-WebRequest -Uri ($BaseUrl + $ep.Path) -Headers $headers -Method GET -UseBasicParsing -TimeoutSec 10
        } catch {
            # still record timing
        }
        $sw.Stop()
        $samples.Add($sw.Elapsed.TotalMilliseconds)
    }
    $arr = $samples.ToArray()
    $p50 = Get-Percentile $arr 0.50
    $p95 = Get-Percentile $arr 0.95
    $max = ($arr | Measure-Object -Maximum).Maximum
    $flag = if ($p95 -gt 300) { "  << OVER BUDGET" } else { "" }
    Write-Host ("{0,-28} {1,8:N0} {2,8:N0} {3,8:N0}{4}" -f $ep.Name, $p50, $p95, $max, $flag)
}

Write-Host ""
Write-Host "Tip: check Server-Timing response header (total / cache / sql) and CMS logs ChatbotLatency*."
