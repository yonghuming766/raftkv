$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
& (Join-Path $root "scripts/build.ps1")
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$java = (Get-Command java).Source
$peers = "127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203,127.0.0.1:7204,127.0.0.1:7205"
$run = Join-Path $root "evidence/benchmark-run"
if (Test-Path $run) { Remove-Item -Recurse -Force $run }
New-Item -ItemType Directory -Force -Path $run | Out-Null
$procs = @()
try {
    for ($i = 0; $i -lt 5; $i++) {
        $nodeArgs = @(
            "-Xms32m", "-Xmx128m", "-cp", "build/classes", "raftkv.Main",
            "--id", "$i", "--peers", $peers,
            "--data-dir", (Join-Path $run "node$i"),
            "--snapshot-threshold", "5000"
        )
        $p = Start-Process -FilePath $java -ArgumentList $nodeArgs -WorkingDirectory $root `
            -RedirectStandardOutput (Join-Path $run "node$i.log") `
            -RedirectStandardError (Join-Path $run "node$i.err") `
            -WindowStyle Hidden -PassThru
        $procs += $p
    }

    $statusText = ""
    for ($t = 0; $t -lt 100; $t++) {
        Start-Sleep -Milliseconds 200
        $out = (@(& $java "-Dfile.encoding=UTF-8" -cp "build/classes" raftkv.Cli --peers $peers status 2>$null) -join "`n")
        if ($out -match "role=LEADER") {
            $statusText = $out
            break
        }
    }
    if (-not $statusText) { throw "No leader elected within 20 seconds" }
    $statusText | Set-Content -LiteralPath "evidence/cluster-status.txt" -Encoding utf8

    & $java "-Dfile.encoding=UTF-8" -cp "build/classes" raftkv.Cli --peers $peers put demo:greeting "hello-raftkv"
    if ($LASTEXITCODE -ne 0) { throw "CLI put failed" }
    & $java "-Dfile.encoding=UTF-8" -cp "build/classes" raftkv.Cli --peers $peers get demo:greeting |
        Tee-Object -FilePath "evidence/cli-smoke.txt"
    if ($LASTEXITCODE -ne 0) { throw "CLI get failed" }

    & $java "-Dfile.encoding=UTF-8" -cp "build/classes" raftkv.tools.LoadRunner `
        --peers $peers --ops 200 --concurrency 4 --value-bytes 64 `
        --output "evidence/benchmark-real.json" 2>&1 |
        Tee-Object -FilePath "evidence/benchmark-console.txt"
    if ($LASTEXITCODE -ne 0) { throw "LoadRunner failed: exit $LASTEXITCODE" }
} finally {
    foreach ($p in $procs) {
        if ($p -and -not $p.HasExited) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        }
    }
    foreach ($p in $procs) {
        try { Wait-Process -Id $p.Id -Timeout 5 -ErrorAction SilentlyContinue } catch {}
    }
    Start-Sleep -Milliseconds 400
}
Write-Output "Benchmark OK: evidence/benchmark-real.json"
