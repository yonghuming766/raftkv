$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
& (Join-Path $root "scripts/build.ps1")
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
New-Item -ItemType Directory -Force -Path "evidence" | Out-Null
& java "-Dfile.encoding=UTF-8" -cp "build/classes;build/test-classes" raftkv.RaftKVTest 2>&1 |
    Tee-Object -FilePath "evidence/unit-tests.txt"
exit $LASTEXITCODE
