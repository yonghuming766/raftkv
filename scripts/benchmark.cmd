@echo off
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0benchmark.ps1"
exit /b %ERRORLEVEL%
