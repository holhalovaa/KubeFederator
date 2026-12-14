@echo off
chcp 65001 >nul
cd /d "%~dp0"
if not defined KF_PORT set "KF_PORT=8001"

where python >nul 2>nul
if errorlevel 1 goto no_python

python app.py
if errorlevel 1 goto failed
goto end

:no_python
echo Python 3.10+ not found. Install Python and add it to PATH.
echo.
pause
exit /b 1

:failed
echo.
echo KubeFederator stopped with an error. Read the message above.
echo.
pause

:end
