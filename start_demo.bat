@echo off
setlocal

REM =========================================================
REM  Cyber Threat Detection - quick demo launcher
REM  Starts Kafka, Airflow, the consumer, the producer and the dashboard.
REM  Requires: Docker Desktop, a running MySQL server, and the .env files
REM  described in README.md.
REM =========================================================

REM Project root = the folder that contains this script.
for %%I in ("%~dp0.") do set "PROJECT_ROOT=%%~fI"

REM Use the project venv if it exists, otherwise fall back to system Python.
set "PYTHON_EXE=%PROJECT_ROOT%\venv\Scripts\python.exe"
if not exist "%PYTHON_EXE%" (
    echo Project venv not found, using system Python.
    set "PYTHON_EXE=python"
)

echo.
echo [1/8] Checking Docker Desktop...
docker info >nul 2>&1
if errorlevel 1 (
    echo Docker Desktop is not running. Start it, wait until it is fully up, then run this script again.
    pause
    exit /b 1
)
echo Docker is running - OK

echo.
echo [2/8] Checking MySQL on 127.0.0.1:3306...
powershell -NoProfile -Command "if ((Test-NetConnection 127.0.0.1 -Port 3306 -WarningAction SilentlyContinue).TcpTestSucceeded) { exit 0 } else { exit 1 }"
if errorlevel 1 (
    echo MySQL is not reachable on port 3306. Start the MySQL service, then run this script again.
    pause
    exit /b 1
)
echo MySQL is reachable - OK

echo.
echo [3/8] Checking .env files...
if not exist "%PROJECT_ROOT%\.env" (
    echo Missing .env in the project root. See the Configuration section in README.md.
    pause
    exit /b 1
)
if not exist "%PROJECT_ROOT%\airflow-docker\.env" (
    echo Missing .env in the airflow-docker folder. See the Configuration section in README.md.
    pause
    exit /b 1
)
echo .env files found - OK

echo.
echo [4/8] Installing Python packages from requirements.txt...
"%PYTHON_EXE%" -m pip install --quiet -r "%PROJECT_ROOT%\requirements.txt"
if errorlevel 1 (
    echo WARNING: Some packages could not be installed. Check the output above.
) else (
    echo Packages ready - OK
)

echo.
echo [5/8] Starting Kafka and Zookeeper...
cd /d "%PROJECT_ROOT%\docker"
docker-compose up -d
if errorlevel 1 (
    echo Failed to start Kafka. Check the Docker output above.
    pause
    exit /b 1
)

echo.
echo [6/8] Waiting for Kafka to accept connections...
set /a TRIES=0
:wait_kafka
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list >nul 2>&1
if not errorlevel 1 goto kafka_ready
set /a TRIES+=1
if %TRIES% GEQ 30 (
    echo Kafka did not become ready in time. Run "docker-compose logs kafka" in the docker folder.
    pause
    exit /b 1
)
timeout /t 3 /nobreak >nul
goto wait_kafka

:kafka_ready
echo Kafka is ready - OK
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic raw-weblogs --partitions 1 --replication-factor 1

echo.
echo [7/8] Starting Airflow...
cd /d "%PROJECT_ROOT%\airflow-docker"
docker-compose up -d

echo.
echo [8/8] Starting consumer, producer and dashboard in separate windows...
start "KAFKA CONSUMER" cmd /k "cd /d "%PROJECT_ROOT%\src" && "%PYTHON_EXE%" consumer.py"
timeout /t 3 /nobreak >nul
start "KAFKA PRODUCER" cmd /k "cd /d "%PROJECT_ROOT%\src" && "%PYTHON_EXE%" producer.py"
start "DASHBOARD" cmd /k "cd /d "%PROJECT_ROOT%\dashboard" && "%PYTHON_EXE%" app.py"

timeout /t 5 /nobreak >nul
start http://127.0.0.1:5000
start http://localhost:8082

echo.
echo =========================================================
echo  DEMO READY
echo  Dashboard   : http://127.0.0.1:5000
echo  Airflow UI  : http://localhost:8082  (local demo login: admin / admin123)
echo  Consumer, producer and dashboard run in their own windows.
echo  First Airflow start can take 1-2 minutes - refresh the page if it is not up yet.
echo =========================================================
pause