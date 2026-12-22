$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
& (Join-Path $root "scripts/build.ps1")
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& java "-Dfile.encoding=UTF-8" -cp "build/classes" raftkv.tools.ClusterChaosTest `
    --dir "evidence/chaos-run" --base-port 7101 --rounds 3 --preload 25 `
    --output "evidence/chaos-real.json" 2>&1 |
    Tee-Object -FilePath "evidence/chaos-console.txt"
exit $LASTEXITCODE
