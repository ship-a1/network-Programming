@echo off
setlocal
chcp 65001 >nul 2>&1
cd /d "%~dp0"
title Clinic Queue Launcher

echo ==========================================================
echo   Hospital Clinic Queue System - one-click launcher
echo   Root: %CD%
echo ==========================================================
echo.

REM ---- 1. Locate a Python interpreter (python or python3) ----
set "PY=python"
where python >nul 2>&1
if not errorlevel 1 goto PY_OK
set "PY=python3"
where python3 >nul 2>&1
if not errorlevel 1 goto PY_OK
echo [ERROR] Neither python nor python3 found in PATH. Install Python 3.10+ first.
goto FAIL
:PY_OK
for /f "tokens=*" %%v in ('%PY% -V 2^>^&1') do echo [OK] %%v

REM ---- 2. Dependency: aiohttp (auto-install on first run) ----
%PY% -c "import aiohttp" >nul 2>&1
if not errorlevel 1 goto DEP_OK
echo [....] aiohttp missing - installing from requirements.txt ...
%PY% -m pip install -r requirements.txt
if errorlevel 1 (
  echo [ERROR] pip install failed. Run manually: %PY% -m pip install -r requirements.txt
  goto FAIL
)
:DEP_OK
echo [OK] aiohttp available

REM ---- 3. Frontend files ----
if not exist "web\index.html" (
  echo [ERROR] web\index.html is missing - frontend not present.
  goto FAIL
)
echo [OK] frontend files found

REM ---- 4. Mode selection ----
if /i "%~1"=="mock" goto MODE_MOCK
echo.
echo [MODE] REAL - backend A (9000) + gateway C (8080)

REM ---- 5a. Backend A on 9000 ----
%PY% -c "import socket,sys; sys.exit(0 if socket.socket().connect_ex(('127.0.0.1',9000))==0 else 1)" >nul 2>&1
if not errorlevel 1 goto A_READY
start "A-Backend 9000" cmd /k %PY% -m server.server
%PY% -c "import socket,time,sys; ok=any((time.sleep(0.2) or socket.socket().connect_ex(('127.0.0.1',9000))==0) for _ in range(50)); sys.exit(0 if ok else 1)" >nul 2>&1
if errorlevel 1 (
  echo [ERROR] Backend A did not listen on 9000 within 10s. See the A-Backend window.
  goto FAIL
)
echo [OK] Backend A ready on 127.0.0.1:9000
goto GATEWAY
:A_READY
echo [OK] Port 9000 already in use - reusing the running backend A.

:GATEWAY
REM ---- 5b. Gateway C on 8080 (also hosts web/ pages) ----
%PY% -c "import socket,sys; sys.exit(0 if socket.socket().connect_ex(('127.0.0.1',8080))==0 else 1)" >nul 2>&1
if not errorlevel 1 goto C_READY
start "C-Gateway 8080" cmd /k %PY% -m gateway.gateway
%PY% -c "import socket,time,sys; ok=any((time.sleep(0.2) or socket.socket().connect_ex(('127.0.0.1',8080))==0) for _ in range(50)); sys.exit(0 if ok else 1)" >nul 2>&1
if errorlevel 1 (
  echo [ERROR] Gateway C did not listen on 8080 within 10s. See the C-Gateway window.
  goto FAIL
)
echo [OK] Gateway C ready on 127.0.0.1:8080
goto OPEN
:C_READY
echo [OK] Port 8080 already in use - reusing the running gateway.
goto OPEN

:MODE_MOCK
echo.
echo [MODE] MOCK - gateway serves a fake queue; backend A is NOT started.
%PY% -c "import socket,sys; sys.exit(0 if socket.socket().connect_ex(('127.0.0.1',8080))==0 else 1)" >nul 2>&1
if not errorlevel 1 goto C_READY
start "C-Gateway 8080 MOCK" cmd /k %PY% -m gateway.gateway --mock
%PY% -c "import socket,time,sys; ok=any((time.sleep(0.2) or socket.socket().connect_ex(('127.0.0.1',8080))==0) for _ in range(50)); sys.exit(0 if ok else 1)" >nul 2>&1
if errorlevel 1 (
  echo [ERROR] Gateway C did not listen on 8080 within 10s. See the C-Gateway window.
  goto FAIL
)
echo [OK] Gateway C (mock) ready on 127.0.0.1:8080
goto OPEN

:OPEN
REM ---- 6. Open browser and print the page list ----
if /i "%WB_NO_BROWSER%"=="1" goto INFO
start "" "http://127.0.0.1:8080/"
echo [OK] Browser opened: http://127.0.0.1:8080/
:INFO
echo.
echo ----------------------------------------------------------
echo   Pages (open more tabs as needed):
echo     Home       http://127.0.0.1:8080/
echo     Register   http://127.0.0.1:8080/register.html
echo     Doctor     http://127.0.0.1:8080/doctor.html
echo     Display    http://127.0.0.1:8080/display.html
echo     Network    http://127.0.0.1:8080/net.html
echo ----------------------------------------------------------
echo   Service windows (A-Backend / C-Gateway) keep running.
echo   Close those windows to STOP the services.
echo   Tip: %~nx0 mock   = frontend only, no backend A
echo.
if /i "%WB_NO_BROWSER%"=="1" goto END
echo Press any key to close this launcher (services keep running).
pause >nul
goto END

:FAIL
echo.
echo [FAILED] Launch aborted.
if /i "%WB_NO_BROWSER%"=="1" exit /b 1
pause >nul
exit /b 1

:END
endlocal
exit /b 0
