@echo off
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0chaos-test.ps1"
exit /b %ERRORLEVEL%
