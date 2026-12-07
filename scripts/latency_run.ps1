# Live latency run: fresh topics, consumer first, producer only after the group has joined.
# Usage (repo root, venv active):
#   .\scripts\latency_run.ps1 -Tag a
#   .\scripts\latency_run.ps1 -Tag b -Batch 100 -Poll 0.05
param(
    [string]$Tag = "a",
    [int]$Batch = 500,
    [double]$Poll = 0.2,
    [int]$Rate = 500,
    [int]$Limit = 30000
)
$ErrorActionPreference = "Stop"
$t = "tl-$Tag"; $a = "al-$Tag"; $d = "dl-$Tag"
$log = "lat-$Tag.log"
Remove-Item $log, "$log.err" -ErrorAction SilentlyContinue

foreach ($n in @(@($t, 6), @($a, 6), @($d, 3))) {
    docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --create --if-not-exists --topic $n[0] --partitions $n[1] --replication-factor 3 | Out-Null
}

# python -u: unbuffered, so the "assigned" line reaches the log file immediately
$args = "-u src\consumer.py --topic $t --alerts-topic $a --dlq-topic $d --group g-$Tag --batch $Batch --poll-timeout $Poll --exit-after-idle 25"
$p = Start-Process python -ArgumentList $args -RedirectStandardOutput $log -RedirectStandardError "$log.err" -PassThru -NoNewWindow

$ready = $false
for ($i = 0; $i -lt 90; $i++) {
    Start-Sleep 1
    if ((Test-Path $log) -and (Select-String -Path $log -Pattern "recovery\] assigned" -Quiet)) { $ready = $true; break }
}
if (-not $ready) { Write-Host "consumer never joined the group; see $log.err"; taskkill /PID $p.Id /F /T | Out-Null; exit 1 }
Start-Sleep 3

python src\producer.py --data ..\fraud-sentinel\data\enhanced\enhanced_final.csv --topic $t --skip 5525591 --limit $Limit --rate $Rate
$p.WaitForExit()

Write-Host "=== consumer result (batch=$Batch poll=$Poll rate=$Rate) ==="
Get-Content $log | Select-Object -Last 6
