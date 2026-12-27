@echo off
rem Windows wrapper for tunnel.ps1 (no PowerShell execution-policy prompt).
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0tunnel.ps1" %*
