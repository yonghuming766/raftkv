$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

Remove-Item -Recurse -Force "build/classes", "build/test-classes" -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force -Path "build/classes", "build/test-classes" | Out-Null

$main = @(Get-ChildItem "src/main/java" -Recurse -Filter "*.java" | ForEach-Object FullName)
& javac -encoding UTF-8 -d "build/classes" @main
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$test = @(Get-ChildItem "src/test/java" -Recurse -Filter "*.java" | ForEach-Object FullName)
& javac -encoding UTF-8 -cp "build/classes" -d "build/test-classes" @test
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

& jar cfe "build/raftkv.jar" raftkv.Main -C "build/classes" .
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Output "Build OK: build/classes, build/test-classes, build/raftkv.jar"
